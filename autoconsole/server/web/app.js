(function () {
  "use strict";

  const state = {
    token: localStorage.getItem("autoconsole.token") || "",
    agents: [],
    artifacts: [],
    tasks: {},
    taskOrder: [],
    selectedAgents: new Set(),
    selectedAgentId: null,
    currentTaskId: null,
    ws: null,
    waiters: [],
    browseStack: {},
    lastPicker: null,
    uploading: false,
  };

  const $ = (id) => document.getElementById(id);
  const esc = (value) =>
    String(value === undefined || value === null ? "" : value).replace(/[&<>"']/g, (c) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    })[c]);

  function toast(message, kind) {
    const box = $("toast");
    box.textContent = message;
    box.className = "toast" + (kind ? " " + kind : "");
    clearTimeout(box._timer);
    box._timer = setTimeout(() => box.classList.add("hidden"), kind === "error" ? 9000 : 3500);
  }

  function fmtBytes(value) {
    if (!value && value !== 0) return "-";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let size = Number(value);
    let index = 0;
    while (size >= 1024 && index < units.length - 1) {
      size /= 1024;
      index += 1;
    }
    return `${size.toFixed(index === 0 ? 0 : 1)} ${units[index]}`;
  }

  function fmtTime(iso) {
    if (!iso) return "-";
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toLocaleString(undefined, { hour12: false });
  }

  function authHeaders() {
    return { Authorization: "Bearer " + state.token };
  }

  async function api(path, options) {
    const opts = Object.assign({ headers: {} }, options || {});
    opts.headers = Object.assign({}, authHeaders(), opts.headers || {});
    const response = await fetch(path, opts);
    if (response.status === 401) {
      openTokenModal(true);
      throw new Error("令牌无效，请重新填写");
    }
    const text = await response.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch (err) {
      data = { detail: text };
    }
    if (!response.ok) {
      const detail = data && (data.detail || data.error) ? data.detail || data.error : response.statusText;
      throw new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
    }
    return data;
  }

  function postJson(path, payload) {
    return api(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
  }

  function applyTheme(theme) {
    const value = theme === "dark" ? "dark" : "light";
    document.documentElement.dataset.theme = value;
    localStorage.setItem("autoconsole.theme", value);
    const button = $("themeBtn");
    if (button) button.title = value === "dark" ? "切换到亮模式" : "切换到暗模式";
  }

  function setLink(stateName, text) {
    const node = $("linkState");
    node.className = "link-state " + stateName;
    $("linkText").textContent = text;
  }

  function connect() {
    if (!state.token) {
      setLink("bad", "缺少令牌");
      openTokenModal(false);
      return;
    }
    if (state.ws) {
      try {
        state.ws.close();
      } catch (err) {
        /* ignore */
      }
    }
    const scheme = location.protocol === "https:" ? "wss://" : "ws://";
    const socket = new WebSocket(`${scheme}${location.host}/ws/gui?token=${encodeURIComponent(state.token)}`);
    state.ws = socket;
    setLink("", "连接中…");
    socket.onopen = () => {
      setLink("ok", "已连接");
      refreshAll();
    };
    socket.onclose = () => {
      setLink("bad", "连接断开");
      setTimeout(connect, 3000);
    };
    socket.onerror = () => setLink("bad", "连接异常");
    socket.onmessage = (event) => {
      let message;
      try {
        message = JSON.parse(event.data);
      } catch (err) {
        return;
      }
      handleServerMessage(message);
    };
  }

  function handleServerMessage(message) {
    if (message.type === "state") {
      state.agents = message.agents || [];
      state.artifacts = message.artifacts || [];
      mergeTasks(message.tasks || []);
      renderAll();
    } else if (message.type === "agents") {
      state.agents = message.agents || [];
      renderAgents();
    } else if (message.type === "artifacts") {
      state.artifacts = message.artifacts || [];
      renderArtifacts();
    } else if (message.type === "task") {
      mergeTasks([message.task]);
      if (message.log && message.task.id === state.currentTaskId) {
        appendLog(message.log);
      }
      renderTasks();
      renderStats();
      settleWaiters(message.task);
    }
  }

  function mergeTasks(tasks) {
    (tasks || []).forEach((task) => {
      state.tasks[task.id] = Object.assign({}, state.tasks[task.id] || {}, task);
      if (!state.taskOrder.includes(task.id)) state.taskOrder.unshift(task.id);
    });
    if (state.taskOrder.length > 400) {
      state.taskOrder.slice(400).forEach((id) => delete state.tasks[id]);
      state.taskOrder = state.taskOrder.slice(0, 400);
    }
  }

  function settleWaiters(task) {
    if (task.status !== "success" && task.status !== "failed" && task.status !== "cancelled") return;
    const pending = state.waiters.slice();
    state.waiters = [];
    pending.forEach((waiter) => {
      if (waiter.kind !== task.kind) {
        state.waiters.push(waiter);
        return;
      }
      if (waiter.agentId && waiter.agentId !== task.agent_id) {
        state.waiters.push(waiter);
        return;
      }
      waiter.resolve(task);
    });
  }

  function waitForTask(agentId, kind, timeoutMs) {
    return new Promise((resolve, reject) => {
      const waiter = { agentId, kind, resolve };
      state.waiters.push(waiter);
      setTimeout(() => {
        state.waiters = state.waiters.filter((item) => item !== waiter);
        reject(new Error("等待任务结果超时"));
      }, timeoutMs || 60000);
    });
  }

  async function refreshAll() {
    try {
      const data = await api("/api/state");
      state.agents = data.agents || [];
      state.artifacts = data.artifacts || [];
      mergeTasks(data.tasks || []);
      renderAll();
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function renderAll() {
    renderAgents();
    renderArtifacts();
    renderTasks();
    renderStats();
    syncAgentSelects();
  }

  function renderStats() {
    $("statAgents").textContent = state.agents.filter((agent) => agent.online).length;
    $("statArtifacts").textContent = state.artifacts.length;
    $("statTasks").textContent = state.taskOrder.length;
  }

  function selectedAgentList() {
    return state.agents.filter((agent) => state.selectedAgents.has(agent.id));
  }

  function renderAgents() {
    const list = $("agentList");
    if (!state.agents.length) {
      list.innerHTML = '<div class="muted" style="padding:12px">暂无机器连接。请在 worker 机器上运行 autoconsole agent。</div>';
    } else {
      list.innerHTML = state.agents
        .map((agent) => {
          const info = agent.info || {};
          const agentState = agent.state || {};
          const workers = agentState.workers || [];
          const projects = agentState.projects || [];
          return `
          <div class="agent ${agent.online ? "on" : ""} ${state.selectedAgents.has(agent.id) ? "selected" : ""}" data-id="${esc(agent.id)}">
            <div class="agent-top">
              <div class="agent-name"><i class="dot"></i>${esc(agent.name)}</div>
              <input type="checkbox" data-check="${esc(agent.id)}" ${state.selectedAgents.has(agent.id) ? "checked" : ""} />
            </div>
            <div class="agent-meta">${esc(agentState.api_url || info.prefect_api_url || "-")}</div>
            <div class="agent-tags">
              <span class="tag">${esc(agentState.prefect || info.prefect_version || "prefect ?")}</span>
              <span class="tag">${projects.length} 个项目</span>
              ${workers.length ? `<span class="tag green">${workers.length} worker</span>` : ""}
            </div>
          </div>`;
        })
        .join("");
    }
    $("selectionCount").textContent = "已选 " + state.selectedAgents.size;
    $("selectAllAgents").checked = state.agents.length > 0 && state.selectedAgents.size === state.agents.length;
    renderAgentDetail();
  }

  function renderAgentDetail() {
    const box = $("agentDetail");
    const agent = state.agents.find((item) => item.id === state.selectedAgentId);
    if (!agent) {
      box.className = "agent-detail muted";
      box.textContent = "选择一台机器查看详情";
      return;
    }
    const info = agent.info || {};
    const agentState = agent.state || {};
    box.className = "agent-detail";
    box.innerHTML = `
      <dl>
        <dt>标识</dt><dd>${esc(agent.id)}</dd>
        <dt>地址</dt><dd>${esc(agent.remote || "-")}</dd>
        <dt>连接</dt><dd>${esc(fmtTime(agent.connected_at))}</dd>
        <dt>心跳</dt><dd>${esc(fmtTime(agent.last_seen))}</dd>
        <dt>工作目录</dt><dd>${esc(agentState.work_dir || info.work_dir || "-")}</dd>
        <dt>项目</dt><dd>${esc((agentState.projects || []).join(", ") || "-")}</dd>
        <dt>Prefect</dt><dd>${esc(agentState.api_url || "-")} / ${esc(agentState.prefect || "-")}</dd>
        <dt>Worker</dt><dd>${esc((agentState.workers || []).map((w) => w.pool + ":" + w.type + (w.running ? "" : "(停止)")).join(", ") || "-")}</dd>
      </dl>`;
  }

  function syncAgentSelects() {
    ["browseAgent", "deployListAgent", "workerAgent", "runsAgent"].forEach((id) => {
      const select = $(id);
      if (!select) return;
      const previous = select.value;
      const online = state.agents.filter((agent) => agent.online);
      select.innerHTML = online
        .map((agent) => `<option value="${esc(agent.id)}">${esc(agent.name)}</option>`)
        .join("");
      if (previous && online.some((agent) => agent.id === previous)) select.value = previous;
      else if (online.length === 1) select.value = online[0].id;
    });
  }

  function renderArtifacts() {
    const options = state.artifacts
      .map((artifact) => `<option value="${esc(artifact.id)}">${esc(artifact.name)} · ${artifact.file_count} 文件 · ${fmtBytes(artifact.total_size)}</option>`)
      .join("");
    ["syncArtifact"].forEach((id) => {
      const select = $(id);
      const previous = select.value;
      select.innerHTML = options || '<option value="">（暂无制品）</option>';
      if (previous && state.artifacts.some((item) => item.id === previous)) select.value = previous;
    });

    $("artifactList").innerHTML = state.artifacts
      .map(
        (artifact) => `
        <div class="artifact">
          <div>
            <div class="name">${esc(artifact.name)}</div>
            <div class="sub">${esc(fmtTime(artifact.created_at))} · ${artifact.file_count} 文件 · ${fmtBytes(artifact.total_size)}${artifact.note ? " · " + esc(artifact.note) : ""}</div>
          </div>
          <div>
            <button class="ghost small" data-fill="${esc(artifact.id)}">选用</button>
            <button class="danger small" data-del="${esc(artifact.id)}">删除</button>
          </div>
        </div>`
      )
      .join("");
  }

  function statusBadge(status) {
    const map = {
      success: ["ok", "成功"],
      failed: ["bad", "失败"],
      running: ["warn", "执行中"],
      pending: ["", "等待"],
      cancelled: ["warn", "已取消"],
    };
    const item = map[status] || ["", status || "-"];
    return `<span class="badge ${item[0]}">${esc(item[1])}</span>`;
  }

  function renderTasks() {
    const rows = state.taskOrder
      .map((id) => state.tasks[id])
      .filter(Boolean)
      .slice(0, 120)
      .map(
        (task) => `
        <tr data-task="${esc(task.id)}" class="${task.id === state.currentTaskId ? "active" : ""}">
          <td>${esc(fmtTime(task.created_at))}</td>
          <td>${esc(task.agent_name)}</td>
          <td>${esc(task.title || task.kind)}${task.step_count > 1 ? ` (${task.step_index + 1}/${task.step_count})` : ""}</td>
          <td>${statusBadge(task.status)}</td>
        </tr>`
      )
      .join("");
    $("taskTable").querySelector("tbody").innerHTML = rows || '<tr><td colspan="4" class="muted">暂无任务</td></tr>';
  }

  function appendLog(entry) {
    const view = $("logView");
    if (view.dataset.placeholder === "1") {
      view.textContent = "";
      view.dataset.placeholder = "";
    }
    const filter = $("logStreamFilter").value;
    if (filter && entry.stream !== filter) return;
    const line = document.createElement("div");
    line.className = entry.stream || "info";
    const time = document.createElement("span");
    time.className = "ts";
    time.textContent = entry.ts ? fmtTime(entry.ts).split(" ")[1] || entry.ts : "";
    line.appendChild(time);
    line.appendChild(document.createTextNode(entry.text));
    const atBottom = view.scrollHeight - view.scrollTop - view.clientHeight < 40;
    view.appendChild(line);
    if (atBottom) view.scrollTop = view.scrollHeight;
  }

  async function openTask(taskId) {
    state.currentTaskId = taskId;
    renderTasks();
    const view = $("logView");
    view.textContent = "";
    view.dataset.placeholder = "";
    try {
      const data = await api(`/api/tasks/${taskId}`);
      const task = data.task;
      $("logTitle").textContent = `日志 · ${task.agent_name} · ${task.title || task.kind}`;
      (task.logs || []).forEach(appendLog);
      if (task.error) {
        appendLog({ stream: "error", text: `${task.error.kind}: ${task.error.message}` });
        if (task.error.detail) appendLog({ stream: "error", text: task.error.detail });
      }
      if (task.result !== null && task.result !== undefined) {
        appendLog({ stream: "info", text: "结果: " + JSON.stringify(task.result, null, 2) });
      }
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function pickLabel(inputId) {
    const input = $(inputId);
    const files = Array.from(input.files || []);
    if (!files.length) return "";
    const first = files[0].webkitRelativePath || files[0].name;
    if (inputId === "folderPicker") return first.split("/")[0] + "/";
    return files.length > 1 ? `${first} 等 ${files.length} 个文件` : first;
  }

  function rememberPick(inputId) {
    const label = pickLabel(inputId);
    const info = $("pickedInfo");
    if (label) {
      state.lastPicker = inputId;
      info.textContent = `已选择：${label}`;
      info.classList.add("has-file");
    } else {
      info.textContent = "尚未选择文件或文件夹";
      info.classList.remove("has-file");
    }
  }

  async function uploadArtifact(inputId) {
    let input = $(inputId || state.lastPicker);
    let files = Array.from((input && input.files) || []);
    if (!files.length) {
      input = $(inputId === "folderPicker" ? "filePicker" : "folderPicker");
      files = Array.from((input && input.files) || []);
    }
    if (!input || !files.length) {
      toast("请先选择文件或文件夹", "error");
      return;
    }
    if (state.uploading) {
      toast("正在上传，请稍候", "error");
      return;
    }
    const form = new FormData();
    files.forEach((file) => {
      const rel = file.webkitRelativePath || file.name;
      form.append("files", file, rel);
    });
    const first = files[0].webkitRelativePath;
    const guessName = first ? first.split("/")[0] : files[0].name;
    form.append("name", $("artifactName").value.trim() || guessName);
    form.append("note", $("artifactNote").value.trim());

    const progress = $("uploadProgress");
    const bar = progress.querySelector(".bar");
    const label = progress.querySelector("span");
    progress.classList.remove("hidden");
    bar.style.right = "100%";
    label.textContent = "0%";
    state.uploading = true;
    $("uploadBtn").disabled = true;

    const xhr = new XMLHttpRequest();
    xhr.open("POST", "/api/artifacts/upload");
    xhr.setRequestHeader("Authorization", "Bearer " + state.token);
    xhr.upload.onprogress = (event) => {
      if (!event.lengthComputable) return;
      const percent = Math.round((event.loaded / event.total) * 100);
      bar.style.right = 100 - percent + "%";
      label.textContent = percent + "%";
    };
    xhr.onload = () => {
      state.uploading = false;
      $("uploadBtn").disabled = false;
      progress.classList.add("hidden");
      let payload = null;
      try {
        payload = JSON.parse(xhr.responseText);
      } catch (err) {
        payload = null;
      }
      if (xhr.status >= 200 && xhr.status < 300) {
        const action = payload.replaced ? "已覆盖" : "已上传";
        toast(`制品「${payload.artifact.name}」${action}：${payload.artifact.file_count} 个文件`, "ok");
      } else {
        toast((payload && payload.detail) || "上传失败", "error");
      }
    };
    xhr.onerror = () => {
      state.uploading = false;
      $("uploadBtn").disabled = false;
      progress.classList.add("hidden");
      toast("上传失败：网络错误", "error");
    };
    xhr.send(form);
  }

  async function dispatch(agentIds, steps, label) {
    const agents = agentIds.length ? agentIds : Array.from(state.selectedAgents);
    if (!agents.length) {
      toast("请先在左侧勾选至少一台机器", "error");
      return [];
    }
    try {
      const data = await postJson("/api/tasks", { agent_ids: agents, steps });
      toast(`${label} 已下发到 ${agents.length} 台机器`, "ok");
      return data.tasks || [];
    } catch (err) {
      toast(err.message, "error");
      return [];
    }
  }

  async function doSync() {
    const artifactId = $("syncArtifact").value;
    if (!artifactId) {
      toast("请先上传一个制品", "error");
      return;
    }
    await dispatch([], [
      {
        kind: "sync_files",
        title: "同步文件",
        params: {
          artifact_id: artifactId,
          target_dir: $("syncTarget").value.trim() || "",
          overwrite: $("syncMode").value,
          delete_extra: $("syncMode").value === "replace",
        },
      },
    ], "文件同步");
  }

  function poolQueryAgentId() {
    const selected = selectedAgentList().filter((agent) => agent.online);
    if (selected.length) return selected[0].id;
    const online = state.agents.filter((agent) => agent.online);
    return online.length ? online[0].id : "";
  }

  function fillPools(selectId, names, keep) {
    const sel = $(selectId);
    const list = (names || []).slice().sort();
    if (keep && list.indexOf(keep) === -1) list.unshift(keep);
    if (!list.length) list.push(keep || "autoconsole");
    sel.innerHTML = list.map((name) => `<option value="${esc(name)}">${esc(name)}</option>`).join("");
    sel.value = list.indexOf(keep) !== -1 ? keep : list[0];
  }

  async function refreshPools(selectId) {
    const agentId = poolQueryAgentId();
    if (!agentId) {
      toast("没有在线机器，无法查询 work pool", "error");
      return;
    }
    const keep = $(selectId).value;
    try {
      await postJson("/api/tasks", {
        agent_ids: [agentId],
        steps: [{ kind: "prefect_info", title: "查询 work pool", params: {} }],
      });
      const task = await waitForTask(agentId, "prefect_info", 30000);
      if (task.status !== "success") throw new Error(task.error ? task.error.message : "查询失败");
      fillPools(selectId, (task.result && task.result.work_pools) || [], keep);
    } catch (err) {
      toast("获取 work pool 失败：" + err.message, "error");
    }
  }

  function bindPoolDropdown(selectId) {
    let refreshing = false;
    $(selectId).onmousedown = (event) => {
      event.preventDefault();
      if (refreshing) return;
      refreshing = true;
      refreshPools(selectId).finally(() => {
        refreshing = false;
        try {
          $(selectId).showPicker();
        } catch (err) {
          /* 浏览器不支持时，数据已就绪，下次点击直接展开 */
        }
      });
    };
  }

  async function doDeploy() {
    const project = $("deployProject").value.trim() || "";
    const pool = $("deployPool").value.trim() || "autoconsole";
    const entrypoint = $("deployEntrypoint").value.trim();
    if (!entrypoint) {
      toast("请填写入口，例如 flow.py:etl_flow", "error");
      return;
    }
    const paramsText = $("deployParams").value.trim();
    if (paramsText) {
      try {
        const parsed = JSON.parse(paramsText);
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("必须是 JSON 对象");
      } catch (err) {
        toast("参数 JSON 无效: " + err.message, "error");
        return;
      }
    }
    const spec = {
      project,
      entrypoint,
      flow_name: $("deployFlowName").value.trim(),
      deployment_name: $("deployName").value.trim() || "",
      work_pool: pool,
      tags: $("deployTags").value,
      schedules: $("deploySchedules").value,
      parameters_text: paramsText,
      paused: $("deployPaused").value === "true",
    };
    const steps = [];
    if ($("deployStartWorker").checked) {
      steps.push({ kind: "ensure_work_pool", title: "创建 work pool", params: { pool, pool_type: "process" } });
      steps.push({ kind: "start_worker", title: "启动 worker", params: { pool, worker_type: "process" } });
    }
    if ($("deployInstallDeps").checked) {
      steps.push({ kind: "install_deps", title: "安装依赖", params: { project } });
    }
    steps.push({ kind: "deploy_flow", title: "部署 flow", params: { spec } });
    await dispatch([], steps, "部署");
  }

  async function browse() {
    const agentId = $("browseAgent").value;
    if (!agentId) {
      toast("没有在线机器", "error");
      return;
    }
    const path = $("browsePath").value.trim();
    await dispatch([agentId], [{ kind: "browse_files", title: "浏览目录", params: { path } }], "目录请求");
    try {
      const task = await waitForTask(agentId, "browse_files", 60000);
      if (task.status !== "success") {
        toast(task.error ? task.error.message : "浏览失败", "error");
        return;
      }
      renderBrowse(agentId, task.result);
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function renderBrowse(agentId, data) {
    const stack = state.browseStack[agentId] || [];
    $("browsePath").value = data.path || "";
    const crumbs = ['<a data-path="">根目录</a>'];
    const parts = (data.path || "").split("/").filter(Boolean);
    let accumulated = "";
    parts.forEach((part) => {
      accumulated = accumulated ? accumulated + "/" + part : part;
      crumbs.push(`<a data-path="${esc(accumulated)}">${esc(part)}</a>`);
    });
    $("breadcrumbs").innerHTML = crumbs.join("<span>/</span>");
    $("breadcrumbs").dataset.agent = agentId;

    const tree = $("fileTree");
    if (!data.entries.length) {
      tree.innerHTML = '<div class="muted">（空目录）</div>';
    } else {
      tree.innerHTML = data.entries
        .map((entry) => {
          const full = data.path ? data.path + "/" + entry.name : entry.name;
          const icon = entry.is_dir ? "[D]" : fmtBytes(entry.size);
          return `<div class="${entry.is_dir ? "dir" : ""}" data-full="${esc(full)}" data-dir="${entry.is_dir}">${icon} ${esc(entry.name)}</div>`;
        })
        .join("");
    }
    stack.length = 0;
  }

  async function openFile(agentId, path) {
    await dispatch([agentId], [{ kind: "read_file", title: "读取文件", params: { path } }], "文件读取");
    try {
      const task = await waitForTask(agentId, "read_file", 60000);
      const view = $("fileViewer");
      if (task.status !== "success") {
        view.textContent = task.error ? task.error.message : "读取失败";
        return;
      }
      const result = task.result || {};
      if (result.binary) {
        view.textContent = `二进制文件，${fmtBytes(result.size)}，不支持预览`;
      } else {
        view.textContent = (result.content || "") + (result.truncated ? "\n\n... 内容已截断 ..." : "");
      }
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function refreshDeployments() {
    const agentId = $("deployListAgent").value;
    if (!agentId) return;
    await dispatch([agentId], [{ kind: "list_deployments", title: "查询 deployment", params: {} }], "查询");
    try {
      const task = await waitForTask(agentId, "list_deployments", 120000);
      const body = $("deploymentTable").querySelector("tbody");
      if (task.status !== "success") {
        body.innerHTML = `<tr><td colspan="5" class="muted">${esc(task.error ? task.error.message : "查询失败")}</td></tr>`;
        return;
      }
      const items = (task.result && task.result.deployments) || [];
      body.innerHTML = items
        .map(
          (item) => `
          <tr>
            <td>${esc(item.full_name)}</td>
            <td>${esc(item.work_pool_name)}</td>
            <td>${esc(item.entrypoint)}</td>
            <td>${item.paused ? '<span class="badge warn">暂停</span>' : '<span class="badge ok">运行中</span>'}</td>
            <td>
              <button data-act="trigger" data-name="${esc(item.full_name)}">触发</button>
              <button data-act="toggle" data-name="${esc(item.full_name)}" data-paused="${item.paused}">${item.paused ? "恢复" : "暂停"}</button>
              <button class="danger" data-act="undeploy" data-name="${esc(item.full_name)}">删除</button>
            </td>
          </tr>`
        )
        .join("");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function deploymentAction(action, name, paused) {
    const agentId = $("deployListAgent").value;
    if (!agentId) return;
    const map = {
      trigger: { kind: "trigger_deployment", params: { full_name: name } },
      undeploy: { kind: "undeploy_flow", params: { full_name: name } },
      toggle: paused
        ? { kind: "resume_deployment", params: { full_name: name } }
        : { kind: "pause_deployment", params: { full_name: name } },
    };
    const step = map[action];
    await dispatch([agentId], [Object.assign({ title: action + " " + name }, step)], "操作");
    setTimeout(refreshDeployments, 1500);
  }

  async function refreshWorkers() {
    const agentId = $("workerAgent").value;
    if (!agentId) return;
    await dispatch([agentId], [{ kind: "list_workers", title: "查询 worker", params: {} }], "查询");
    try {
      const task = await waitForTask(agentId, "list_workers", 120000);
      const box = $("workerStatus");
      if (task.status !== "success") {
        box.innerHTML = `<div class="status-item"><div class="sub">${esc(task.error ? task.error.message : "查询失败")}</div></div>`;
        return;
      }
      const result = task.result || {};
      const pools = result.pools || [];
      const local = result.local || [];
      if (!pools.length && !local.length) {
        box.innerHTML = '<div class="muted">该机器上还没有 work pool</div>';
        return;
      }
      box.innerHTML = pools
        .map(
          (pool) => `
          <div class="status-item">
            <div class="line1">
              <strong>${esc(pool.pool)}</strong>
              <span class="badge ${pool.status === "READY" ? "ok" : "warn"}">${esc(pool.status)} · ${esc(pool.pool_type)}</span>
            </div>
            <div class="sub">${
              pool.workers.length
                ? pool.workers
                    .map((worker) => `${esc(worker.name)} · ${esc(worker.status)} · 心跳 ${esc(fmtTime(worker.last_heartbeat))}`)
                    .join("<br>")
                : "暂无 worker 连接该 pool"
            }</div>
          </div>`
        )
        .join("") +
        (local.length
          ? `<div class="status-item"><div class="line1"><strong>本机托管</strong></div><div class="sub">${local
              .map((worker) => `${esc(worker.pool)} · ${esc(worker.type)} · ${worker.running ? "运行中" : "已停止"}`)
              .join("<br>")}</div></div>`
          : "");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function refreshRuns() {
    const agentId = $("runsAgent").value;
    if (!agentId) return;
    const limit = parseInt($("runsLimit").value, 10) || 30;
    await dispatch([agentId], [{ kind: "list_flow_runs", title: "查询 flow run", params: { limit } }], "查询");
    try {
      const task = await waitForTask(agentId, "list_flow_runs", 120000);
      const body = $("runsTable").querySelector("tbody");
      if (task.status !== "success") {
        body.innerHTML = `<tr><td colspan="5" class="muted">${esc(task.error ? task.error.message : "查询失败")}</td></tr>`;
        return;
      }
      const runs = (task.result && task.result.runs) || [];
      const map = { COMPLETED: "ok", FAILED: "bad", RUNNING: "warn", PENDING: "", SCHEDULED: "" };
      body.innerHTML = runs
        .map(
          (run) => `
          <tr>
            <td>${esc(run.flow_name)}</td>
            <td>${esc(run.name || "-")}</td>
            <td><span class="badge ${map[run.state_type] || ""}">${esc(run.state_name || run.state_type || "-")}</span></td>
            <td>${esc(fmtTime(run.start_time || run.scheduled_start_time))}</td>
            <td>${esc(fmtTime(run.end_time))}</td>
          </tr>`
        )
        .join("");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function openTokenModal(force) {
    $("tokenModal").classList.remove("hidden");
    $("tokenInput").value = state.token;
    $("tokenInput").focus();
    if (!force) $("tokenCancel").style.display = "";
  }

  function bind() {
    Array.from(document.querySelectorAll(".tab")).forEach((tab) => {
      tab.onclick = () => {
        Array.from(document.querySelectorAll(".tab")).forEach((item) => item.classList.remove("active"));
        Array.from(document.querySelectorAll(".panel")).forEach((panel) => panel.classList.remove("active"));
        tab.classList.add("active");
        $("tab-" + tab.dataset.tab).classList.add("active");
      };
    });

    $("tokenBtn").onclick = () => openTokenModal(true);
    $("tokenCancel").onclick = () => $("tokenModal").classList.add("hidden");
    $("tokenSave").onclick = () => {
      state.token = $("tokenInput").value.trim();
      localStorage.setItem("autoconsole.token", state.token);
      $("tokenModal").classList.add("hidden");
      connect();
    };
    $("tokenInput").onkeydown = (event) => {
      if (event.key === "Enter") $("tokenSave").click();
    };

    $("agentList").onclick = (event) => {
      const checkbox = event.target.dataset.check;
      if (checkbox) {
        if (state.selectedAgents.has(checkbox)) state.selectedAgents.delete(checkbox);
        else state.selectedAgents.add(checkbox);
        renderAgents();
        return;
      }
      const node = event.target.closest(".agent");
      if (!node) return;
      state.selectedAgentId = node.dataset.id;
      if (!state.selectedAgents.has(node.dataset.id)) state.selectedAgents.add(node.dataset.id);
      renderAgents();
    };

    $("selectAllAgents").onchange = () => {
      if ($("selectAllAgents").checked) state.agents.forEach((agent) => state.selectedAgents.add(agent.id));
      else state.selectedAgents.clear();
      renderAgents();
    };
    $("refreshAgents").onclick = refreshAll;

    $("uploadBtn").onclick = () => {
      const folderInput = $("folderPicker");
      const inputId = state.lastPicker
        || (folderInput.files && folderInput.files.length ? "folderPicker" : "filePicker");
      uploadArtifact(inputId);
    };
    $("folderPicker").onchange = () => rememberPick("folderPicker");
    $("filePicker").onchange = () => rememberPick("filePicker");

    $("artifactList").onclick = async (event) => {
      const fill = event.target.dataset.fill;
      const remove = event.target.dataset.del;
      if (fill) {
        $("syncArtifact").value = fill;
      }
      if (remove) {
        if (!confirm("删除该制品？")) return;
        try {
          await api(`/api/artifacts/${remove}`, { method: "DELETE" });
        } catch (err) {
          toast(err.message, "error");
        }
      }
    };

    $("syncBtn").onclick = doSync;
    $("deployBtn").onclick = doDeploy;
    $("browseBtn").onclick = browse;

    bindPoolDropdown("deployPool");
    bindPoolDropdown("workerPool");

    $("breadcrumbs").onclick = (event) => {
      if (event.target.dataset.path === undefined) return;
      $("browsePath").value = event.target.dataset.path;
      browse();
    };

    $("fileTree").onclick = (event) => {
      const node = event.target.closest("div[data-full]");
      if (!node) return;
      const agentId = $("browseAgent").value;
      if (node.dataset.dir === "true") {
        $("browsePath").value = node.dataset.full;
        browse();
      } else {
        openFile(agentId, node.dataset.full);
      }
    };

    $("refreshDeployments").onclick = refreshDeployments;
    $("deploymentTable").onclick = (event) => {
      const button = event.target.closest("button[data-act]");
      if (!button) return;
      deploymentAction(button.dataset.act, button.dataset.name, button.dataset.paused === "true");
    };

    $("startWorkerBtn").onclick = () => {
      const pool = $("workerPool").value.trim() || "autoconsole";
      dispatch([], [
        { kind: "ensure_work_pool", title: "创建 work pool", params: { pool, pool_type: $("workerType").value } },
        {
          kind: "start_worker",
          title: "启动 worker",
          params: { pool, worker_type: $("workerType").value, limit: parseInt($("workerLimit").value, 10) || 0 },
        },
      ], "启动 worker");
    };
    $("stopWorkerBtn").onclick = () => {
      const pool = $("workerPool").value.trim() || "autoconsole";
      dispatch([], [{ kind: "stop_worker", title: "停止 worker", params: { pool } }], "停止 worker");
    };
    $("refreshWorkers").onclick = refreshWorkers;
    $("refreshRuns").onclick = refreshRuns;

    $("themeBtn").onclick = () => {
      applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
    };
    applyTheme(document.documentElement.dataset.theme);

    $("taskTable").onclick = (event) => {
      const row = event.target.closest("tr[data-task]");
      if (row) openTask(row.dataset.task);
    };
    $("logStreamFilter").onchange = () => {
      if (state.currentTaskId) openTask(state.currentTaskId);
    };
    $("cancelTaskBtn").onclick = async () => {
      if (!state.currentTaskId) return;
      try {
        await postJson(`/api/tasks/${state.currentTaskId}/cancel`, {});
        toast("已发送取消请求", "ok");
      } catch (err) {
        toast(err.message, "error");
      }
    };
  }

  function boot() {
    bind();
    renderAll();
    $("logView").dataset.placeholder = "1";
    if (state.token) connect();
    else openTokenModal(false);
    setInterval(() => {
      if (state.ws && state.ws.readyState === 1) {
        state.ws.send(JSON.stringify({ type: "ping" }));
      }
    }, 25000);
  }

  document.addEventListener("DOMContentLoaded", boot);
})();