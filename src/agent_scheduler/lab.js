"use strict";
const $ = (id) => document.getElementById(id);
const phases = {
  running: "运行中",
  checking: "复核中",
  stopping: "正在停止",
  stop_requested: "已请求停止",
  verified: "已验证",
  failed: "失败",
  interrupted: "中断",
};
let token = sessionStorage.getItem("lab") || "",
  active = null,
  initialized = false,
  selected = "",
  refreshing = false;
function add(parent, tag, text = "") {
  const e = document.createElement(tag);
  e.textContent = text;
  parent.append(e);
  return e;
}
async function api(path, body) {
  const headers = { Authorization: "Bearer " + token };
  if (body) headers["Content-Type"] = "application/json";
  const res = await fetch("/api/" + path, {
    method: body ? "POST" : "GET",
    headers,
    body: JSON.stringify(body),
  });
  if (res.status === 401) {
    token = "";
    sessionStorage.removeItem("lab");
    $("workspace").hidden = true;
    $("login").hidden = false;
  }
  if (!res.ok)
    throw Error(
      { 401: "请重新登录", 409: "实验状态已变化，请刷新后再试", 400: "请检查文档和参数" }[
        res.status
      ] || "请求失败 " + res.status,
    );
  return res.json();
}
function fail(e) {
  $("message").textContent = e.message;
}
async function show(row, state) {
  const data = await api("result/" + row.id);
  selected = row.id;
  const root = $("result");
  root.replaceChildren();
  add(
    root,
    "p",
    state.apps[row.app] +
      "　·　" +
      row.id +
      "　·　" +
      data.events +
      " 条事件　·　" +
      data.edges +
      " 条依赖",
  );
  const start = Math.min(...data.calls.map((c) => c.ready_ns)),
    end = Math.max(...data.calls.map((c) => c.end_ns));
  add(
    root,
    "small",
    "橙色为就绪至准入，绿色为 CPU 调用，蓝色为推理调用。区间含通信与确认，单位为毫秒。",
  );
  const wrap = add(root, "div");
  wrap.className = "scroll";
  const table = add(wrap, "table"),
    head = add(table, "tr");
  for (const k of ["调用", "时间轴", "等待", "准入至结束"]) add(head, "th", k);
  const tasks = data.tasks;
  for (const c of data.calls) {
    const tr = add(table, "tr"),
      [task, node] = c.call_id.split(".");
    add(tr, "td", "文 " + (tasks.indexOf(task) + 1) + " · " + node);
    const track = add(add(tr, "td"), "div");
    track.className = "track";
    function bar(a, b, color) {
      const v = add(track, "i");
      Object.assign(v.style, {
        left: (100 * (a - start)) / (end - start) + "%",
        width: (100 * (b - a)) / (end - start) + "%",
        background: color,
      });
    }
    bar(c.ready_ns, c.admitted_ns, "#efa641");
    bar(c.admitted_ns, c.end_ns, c.kind === "cpu" ? "#0e9074" : "#3472ca");
    add(tr, "td", ((c.admitted_ns - c.ready_ns) / 1e6).toFixed(2));
    add(tr, "td", ((c.end_ns - c.admitted_ns) / 1e6).toFixed(2));
  }
  data.reports.forEach((s, i) => {
    add(root, "hr");
    add(root, "b", "文 " + (i + 1) + "　" + state.docs[row.docs[i]]);
    add(root, "pre", s);
  });
}
async function refresh() {
  if (refreshing) return;
  if (!token) {
    $("login").hidden = false;
    return;
  }
  refreshing = true;
  try {
    const s = await api("state");
    sessionStorage.setItem("lab", token);
    $("login").hidden = true;
    $("workspace").hidden = false;
    if (!initialized) {
      for (const [k, v] of Object.entries(s.apps)) $("app").add(new Option(v, k));
      s.docs.forEach((name, i) => {
        const label = add($("docs"), "label"),
          box = add(label, "input");
        box.type = "checkbox";
        box.value = i;
        box.checked = i === 0;
        label.append(" " + name);
      });
      initialized = true;
    }
    active = s.active;
    $("start").disabled = !!active;
    $("stop").hidden = !active;
    $("stop").disabled = !s.runs.some((r) => r.id === active && r.phase === "running");
    $("status").textContent = active ? "当前批次　" + active : "已连接实验机，当前空闲";
    $("runs").replaceChildren();
    for (const r of s.runs) {
      const tr = add($("runs"), "tr");
      [
        new Date(r.start * 1000).toLocaleTimeString("zh-CN"),
        s.apps[r.app],
        r.docs.length,
        [r.cpu, r.gpu, r.engine].join(" / "),
        r.order === "fifo" ? "FCFS" : "轮转",
      ].forEach((t) => add(tr, "td", t));
      add(tr, "td", phases[r.phase]).className = r.phase === "verified" ? "ok" : "warn";
      add(tr, "td", ((r.end || Date.now() / 1000) - r.start).toFixed(1) + " s");
      const cell = add(tr, "td");
      if (r.phase === "verified")
        add(cell, "button", "查看").onclick = () => show(r, s).catch(fail);
      else add(cell, "small", "编号 " + r.id.slice(-6)).title = r.id;
    }
    const latest = s.runs.find((r) => r.phase === "verified");
    if (latest && !selected && latest === s.runs[0] && !active) await show(latest, s);
  } catch (e) {
    fail(e);
  } finally {
    refreshing = false;
  }
}
$("login").onsubmit = (e) => {
  e.preventDefault();
  token = $("token").value.trim();
  $("token").value = "";
  $("message").textContent = "";
  refresh();
};
$("start").onclick = async () => {
  $("start").disabled = true;
  $("message").textContent = "";
  try {
    const docs = Array.from(document.querySelectorAll("#docs :checked"), (c) => +c.value);
    if (!docs.length) throw Error("请至少选择一篇文档");
    await api("run", {
      app: $("app").value,
      docs,
      cpu: +$("cpu").value,
      gpu: +$("gpu").value,
      engine: +$("engine").value,
      order: $("order").value,
    });
    selected = "";
    $("result").textContent = "正在等待新一轮实验通过复核。";
    await refresh();
  } catch (e) {
    fail(e);
    $("start").disabled = !!active;
  }
};
$("stop").onclick = async () => {
  if (active && confirm("停止本轮新准入并启动清理？"))
    try {
      await api("stop", { id: active });
      await refresh();
    } catch (e) {
      fail(e);
    }
};
refresh();
setInterval(refresh, 2500);
