//! Viewer streams relayed to other cores, including reattachment.

use super::*;

/// A viewer here on a terminal there. It outlives a dropped line: when the
/// line is back, it is attached again on the same channel here.
#[derive(Clone)]
pub struct Relayed {
    pub automatic_input: bool,
    pub line: Arc<Line>,
    pub there: u32,
    pub conn: Arc<Conn>,
    pub machine: String,
    pub params: Value,
    /// `personal:` Consumed bytes credited locally but not yet flushed upstream,
    /// so interactive bursts don't emit a reverse SSH packet per tiny chunk.
    pub unacked_credit: usize,
}

/// `personal:` Batch upstream stream credit until this many bytes are consumed
/// (25% of `wire::WINDOW`, leaving 192 KB open so throughput never stalls).
pub(super) const CREDIT_BATCH: usize = wire::WINDOW / 4;

/// Why an opted-in stream was refused: a hop on the way lost resize support.
pub(super) const RESIZE_LOST: &str = "resize notifications lost";

/// Viewers left waiting by a dropped line to `m` get their terminal back.
pub(super) async fn reattach(core: Arc<Core>, m: Machine, line: Arc<Line>) {
    let waiting: Vec<((usize, u32), Relayed)> = core
        .lock()
        .relayed
        .iter()
        .filter(|(_, r)| r.machine == m.id && !Arc::ptr_eq(&r.line, &line))
        .map(|(k, r)| (*k, r.clone()))
        .collect();
    for ((key, here), r) in waiting {
        // The screen is painted again; the viewer already has its history.
        let mut params = r.params.clone();
        params["history"] = 0.into();
        params["resumed"] = true.into();
        negotiate_resize(&line, &mut params);
        let deadline = deadline_for(&core, "terminal.attach", &params);
        let sink = ((r.conn.clone(), here), r.params["resize_notifications"] == true);
        let reply = line.call_into(&m.name, "terminal.attach", params, Some(sink), deadline).await;
        let lost_resize = matches!(&reply, Err(e) if e.message == RESIZE_LOST);
        let mut st = core.lock();
        // Gone meanwhile (the viewer detached): nothing to resume.
        if !st.relayed.contains_key(&(key, here)) {
            continue;
        }
        let reply = reply.ok();
        if r.automatic_input && reply.as_ref().is_some_and(|reply| !automatic_input(&line, reply)) {
            st.relayed.remove(&(key, here));
            if let Some(there) = reply.as_ref().and_then(|reply| reply["channel"].as_u64()) {
                lock(&line.streams).remove(&(there as u32));
                let _ = line.frames.send(wire::encode(there as u32, wire::CLOSE, b""));
            }
            r.conn.with(|out| out.close(here, b""));
            continue;
        }
        match reply.and_then(|reply| reply["channel"].as_u64()) {
            Some(there) => {
                st.relayed
                    .insert((key, here), Relayed { line: line.clone(), there: there as u32, unacked_credit: 0, ..r });
            }
            None => {
                st.relayed.remove(&(key, here));
                // A downgraded path must not deliver paints sized for the old
                // contract; any other failure still hands over what arrived.
                if lost_resize {
                    r.conn.with(|out| out.close(here, b""));
                } else {
                    r.conn.with(|out| out.finish(here, b""));
                }
            }
        }
    }
}

pub(super) fn automatic_input(line: &Line, reply: &Value) -> bool {
    line.features.iter().any(|f| f == "automatic_input") && reply["automatic_input"] == true
}

pub(super) fn negotiate_resize(line: &Line, params: &mut Value) {
    if params["resize_notifications"] == true && !line.features.iter().any(|f| f == "resize_notifications") {
        params["resize_notifications"] = false.into();
    }
}

/// Opens a viewer here on a terminal there: the stream channel there is
/// relayed to a new channel on this connection, both ways.
pub async fn attach(core: &Core, conn: &Arc<Conn>, m: &Machine, mut params: Value) -> Result<Value, RpcError> {
    let line = line(core, m).await?;
    negotiate_resize(&line, &mut params);
    let here = conn.new_channel();
    conn.with(|out| out.open_paused(here));
    let deadline = deadline_for(core, "terminal.attach", &params);
    match line
        .call_into(&m.name, "terminal.attach", params.clone(), Some(((conn.clone(), here), false)), deadline)
        .await
    {
        Ok(mut r) => {
            let there = r["channel"].as_u64().unwrap_or_default() as u32;
            let enabled = params["observe"] == true
                && params["resize_notifications"] == true
                && r["resize_notifications"] == true;
            r["resize_notifications"] = enabled.into();
            params["resize_notifications"] = enabled.into();
            let automatic_input = automatic_input(&line, &r);
            r["automatic_input"] = automatic_input.into();
            let viewer = Relayed {
                automatic_input,
                line,
                there,
                conn: conn.clone(),
                machine: m.id.clone(),
                params,
                unacked_credit: 0,
            };
            core.lock().relayed.insert((conn_key(conn), here), viewer);
            r["channel"] = here.into();
            Ok(localize(core, &m.name, &[], r))
        }
        Err(e) => {
            conn.with(|out| out.close(here, b""));
            Err(e)
        }
    }
}

/// A viewer's frame for a relayed stream goes there. False: not relayed.
pub fn relay_in(core: &Core, conn: &Arc<Conn>, here: u32, kind: u8, payload: &[u8]) -> bool {
    // Read here: credit our local viewer stream at once, but batch upstream
    // CREDIT frames across the remote link until CREDIT_BATCH bytes accrue.
    if kind == wire::CREDIT && payload.len() == 4 {
        let n = u32::from_le_bytes(payload.try_into().unwrap()) as usize;
        let send = {
            let mut st = core.lock();
            let Some(r) = st.relayed.get_mut(&(conn_key(conn), here)) else { return false };
            r.unacked_credit = r.unacked_credit.saturating_add(n);
            (r.unacked_credit >= CREDIT_BATCH).then(|| {
                let batch = std::mem::take(&mut r.unacked_credit).min(u32::MAX as usize) as u32;
                (r.line.clone(), r.there, batch)
            })
        };
        conn.with(|out| out.credit(here, n));
        if let Some((line, there, batch)) = send {
            let _ = line.frames.send(wire::encode(there, wire::CREDIT, &batch.to_le_bytes()));
        }
        return true;
    }
    let r = {
        let mut st = core.lock();
        let Some(r) = st.relayed.get_mut(&(conn_key(conn), here)) else { return false };
        // What a reattach after a dropped line brings back.
        if kind == wire::RESIZE && payload.len() == 4 {
            r.params["cols"] = u16::from_le_bytes([payload[0], payload[1]]).into();
            r.params["rows"] = u16::from_le_bytes([payload[2], payload[3]]).into();
        } else if kind == wire::FACTS
            && let Ok(display) = serde_json::from_slice::<Value>(payload)
        {
            r.params["display"] = display;
        }
        r.clone()
    };
    // While the line is down this goes nowhere: typing into a gap is lost, not queued.
    let _ = r.line.frames.send(wire::encode(r.there, kind, payload));
    true
}

/// A viewer's connection closed: its relayed streams there end.
pub fn conn_gone(core: &Core, conn: &Arc<Conn>) {
    let key = conn_key(conn);
    let mut st = core.lock();
    let gone: Vec<(u32, Arc<Line>, u32)> = st
        .relayed
        .iter()
        .filter(|((k, _), _)| *k == key)
        .map(|((_, here), r)| (*here, r.line.clone(), r.there))
        .collect();
    for (here, line, there) in gone {
        st.relayed.remove(&(key, here));
        lock(&line.streams).remove(&there);
        let _ = line.frames.send(wire::encode(there, wire::CLOSE, b""));
    }
}
