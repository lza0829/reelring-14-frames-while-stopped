import React, { useEffect, useState } from "react";
import { api } from "../api";

export default function Rules() {
  const [frames, setFrames] = useState(4);
  const [policy, setPolicy] = useState("覆盖最旧");
  const [stopped, setStopped] = useState("丢弃");
  const [err, setErr] = useState("");
  const [ok, setOk] = useState("");

  useEffect(() => {
    api("/环规").then((r) => {
      setFrames(r.frames_per_seg);
      setPolicy(r.full_policy);
      setStopped(r.stopped_policy || "丢弃");
    }).catch((e) => setErr(e.message));
  }, []);

  const save = async () => {
    setErr("");
    setOk("");
    try {
      const r = await api("/环规", {
        method: "POST",
        body: JSON.stringify({
          frames_per_seg: Number(frames),
          full_policy: policy,
          stopped_policy: stopped,
        }),
      });
      setOk(`已记下：每段 ${r.frames_per_seg} 帧，卡满 ${r.full_policy}；停录期间来帧走「${r.stopped_policy}」`);
    } catch (e) {
      setErr(e.message);
    }
  };

  return (
    <section className="sheet">
      <h2>环规</h2>
      <div className="form-line">
        <label>每段帧数 <input type="number" min="2" max="30" value={frames} onChange={(e) => setFrames(e.target.value)} /></label>
        <label>
          卡满
          <select value={policy} onChange={(e) => setPolicy(e.target.value)}>
            <option value="覆盖最旧">覆盖最旧</option>
            <option value="停录">停录</option>
          </select>
        </label>
        <label>
          停录来帧去向
          <select value={stopped} onChange={(e) => setStopped(e.target.value)}>
            <option value="丢弃">丢弃（拒绝，账上不留）</option>
            <option value="寄存">寄存（本名下排队，开录先吃）</option>
          </select>
        </label>
        <button onClick={save}>保存</button>
      </div>
      <p className="hint">
        机位已停录、采集仍送帧时，这些帧<b>永远不会写进已封口旧段、也不会改旧段的已提交索引</b>。
        选「丢弃」：送帧返回拒绝（409），再开录后的新段只从开录后的新帧算起；
        选「寄存」：帧按到达顺序寄存在该机位名下（不是写入中片段），下次开录的第一段先按序吃光寄存，
        寄存够门槛时开录即出现已封口段。
      </p>
      {err && <p className="err">{err}</p>}
      {ok && <p className="ok-line">{ok}</p>}
    </section>
  );
}
