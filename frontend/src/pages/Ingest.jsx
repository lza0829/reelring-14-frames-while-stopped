import React, { useCallback, useEffect, useState } from "react";
import { api } from "../api";

function OutcomeTag({ outcome }) {
  const cls = { 入段: "tag-入段", 寄存: "tag-寄存", 拒绝: "tag-拒绝" }[outcome] || "tag-空";
  return <span className={`tag ${cls}`}>{outcome}</span>;
}

export default function Ingest() {
  const [cams, setCams] = useState([]);
  const [cid, setCid] = useState(1);
  const [last, setLast] = useState(null);
  const [batchLast, setBatchLast] = useState(null);
  const [receipts, setReceipts] = useState([]);
  const [ledger, setLedger] = useState(null);
  const [err, setErr] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    api("/机位").then((rows) => {
      setCams(rows);
      if (rows.length && !rows.some((c) => c.id === cid)) setCid(rows[0].id);
    }).catch((e) => setErr(e.message));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const loadLedger = useCallback(async (cameraId) => {
    try {
      const [rc, lg] = await Promise.all([
        api(`/采集/回执?camera_id=${cameraId}`),
        api(`/寄存?camera_id=${cameraId}`),
      ]);
      setReceipts(Array.isArray(rc) ? rc : []);
      setLedger(lg);
    } catch (e) {
      setErr(e.message);
    }
  }, []);

  useEffect(() => {
    if (cid) loadLedger(cid);
  }, [cid, loadLedger]);

  const push = async () => {
    setErr("");
    setBusy(true);
    try {
      const seg = await api("/采集/送帧", { method: "POST", body: JSON.stringify({ camera_id: cid }) });
      setLast(seg);
      setBatchLast(null);
      await loadLedger(cid);
    } catch (e) {
      setErr(e.message);
      await loadLedger(cid); // 拒绝回执已由后端落账，刷出来给页面看
    } finally {
      setBusy(false);
    }
  };

  const pushBatch = async (frames) => {
    setErr("");
    setBusy(true);
    try {
      const b = await api("/采集/送批", {
        method: "POST",
        body: JSON.stringify({ camera_id: cid, frames }),
      });
      setBatchLast(b);
      setLast(null);
      await loadLedger(cid);
    } catch (e) {
      setErr(e.message);
      await loadLedger(cid);
    } finally {
      setBusy(false);
    }
  };

  const cam = cams.find((c) => c.id === cid);
  const pending = ledger?.pending || [];

  return (
    <section className="sheet">
      <h2>采集</h2>
      <div className="form-line">
        <select value={cid} onChange={(e) => setCid(Number(e.target.value))}>
          {cams.map((c) => (
            <option key={c.id} value={c.id}>{c.name} · {c.rec_state}</option>
          ))}
        </select>
        <button onClick={push} disabled={busy}>送入一帧</button>
        <button className="ghost" onClick={() => pushBatch(2)} disabled={busy}>一笔送两帧</button>
        <button className="ghost" onClick={() => pushBatch(4)} disabled={busy}>一笔送满门槛(4)</button>
        <button className="ghost" onClick={() => loadLedger(cid)}>刷新账</button>
        {cam && <span className="hint-inline">当前机位状态：<span className={`tag tag-${cam.rec_state}`}>{cam.rec_state}</span></span>}
      </div>

      {err && <p className="err">送帧被拒/出错：{err}</p>}

      {last && (
        <div className="receipt-card">
          {last.回执 === "寄存" ? (
            <p>
              <OutcomeTag outcome="寄存" />
              {" "}第 {last.ordinal} 帧已寄存在本机位名下（累计寄存 {last.pending_count} 帧）——
              没有开新片段，下次开录第一段按序先吃。
            </p>
          ) : (
            <p>
              <OutcomeTag outcome="入段" />
              {" "}片段 seq {last.seq} · 槽 {last.slot_no} · 已写 {last.frames} 帧 ·
              <span className={`tag tag-${last.state}`}>{last.state}</span>
              <span className={`tag tag-${last.index_state}`}>{last.index_state}</span>
              {last.sealed_this_frame && <span className="tag tag-已封口">本帧封口并提交索引</span>}
            </p>
          )}
        </div>
      )}

      {batchLast && (
        <div className="receipt-card">
          <p>
            本笔 {batchLast.frame_count} 帧 · 去向：<b>{batchLast.fate}</b>
            {typeof batchLast.pending_count_after === "number" && ` · 笔后寄存数 ${batchLast.pending_count_after}`}
          </p>
          <table className="mini-table">
            <thead><tr><th>笔内序</th><th>回执</th><th>帧数后</th><th>片段</th></tr></thead>
            <tbody>
              {(batchLast.receipts || []).map((r, i) => (
                <tr key={i}>
                  <td className="mono">{r.ordinal ?? i + 1}</td>
                  <td><OutcomeTag outcome={r.outcome || r.回执} /></td>
                  <td>{r.frames_after ?? r.frames ?? "—"}</td>
                  <td className="mono">{r.segment_id ?? r.id ?? "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      <div className="ledger-grid">
        <div>
          <h3>本机位寄存账{ledger ? <>（去向规则：<b>{ledger.policy}</b> · 有效 {ledger.pending_count} · 已吃 {ledger.consumed_count}）</> : null}</h3>
          {pending.length === 0 ? (
            <p className="hint">名下没有待吃的寄存帧。停录期间按「寄存」送来的帧会在这里按到达顺序排队。</p>
          ) : (
            <table>
              <thead><tr><th>寄存序</th><th>寄存行</th><th>状态</th></tr></thead>
              <tbody>
                {pending.map((p) => (
                  <tr key={p.id}>
                    <td className="mono">#{p.ordinal}</td>
                    <td className="mono">pending#{p.id}（批次 {p.batch_id ?? "—"}）</td>
                    <td><span className="tag tag-寄存">{p.state}</span></td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
        <div>
          <h3>采集回执（最近 {receipts.length} 条）</h3>
          {receipts.length === 0 ? (
            <p className="hint">还没有采集回执。每一次送帧（入段 / 寄存 / 拒绝）都会在圆盘上留一条回执。</p>
          ) : (
            <table className="receipt-table">
              <thead>
                <tr><th>时间</th><th>序</th><th>结果</th><th>去向</th><th>片段</th><th>帧/寄存后</th><th>说明</th></tr>
              </thead>
              <tbody>
                {receipts.slice(0, 30).map((r) => (
                  <tr key={r.id}>
                    <td className="mono">{(r.at || "").replace("T", " ").replace("Z", "")}</td>
                    <td className="mono">{r.ordinal}</td>
                    <td><OutcomeTag outcome={r.outcome} /></td>
                    <td>{r.policy ? <span className="tag tag-空">{r.policy}</span> : "—"}</td>
                    <td className="mono">{r.segment_id ?? "—"}</td>
                    <td className="mono">{r.frames_after ?? r.pending_after ?? "—"}</td>
                    <td className="reason-cell" title={r.detail || r.reason || ""}>{r.reason || r.detail || ""}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </section>
  );
}
