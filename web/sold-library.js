(() => {
  "use strict";
  const byId = (id) => document.getElementById(id);
  const state = {page:1, pageSize:50, total:0, query:"", loading:false, actionBusy:false, selected:new Set(), pageKeys:[]};
  const sleep = (milliseconds) => new Promise((resolve) => window.setTimeout(resolve, milliseconds));
  const escapeHTML = (value) => String(value ?? "").replace(/[&<>"]/g, (char) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"})[char]);
  const timeText = (value) => {
    if (!value) return "—";
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString("zh-CN", {hour12:false});
  };
  const planText = (value) => {
    const raw = String(value || "").trim();
    const normalized = raw.toLowerCase().replace(/[^a-z0-9]/g, "");
    return normalized.includes("plus") ? "PLUS" : normalized.includes("free") ? "FREE" : (raw ? raw.toUpperCase() : "未知套餐");
  };
  const healthText = (item) => {
    if (!item.account_present) return ["账号已删除", "bad"];
    const plan = planText(item.plan_type);
    const planError = String(item.plan_check_error || "").trim();
    if (planError) return [`套餐检测失败:${plan}`, "bad", planError];
    const value = String(item.health_status || "unknown").toLowerCase();
    if (item.is_deactivated) return [`封号:${plan}`, "bad"];
    if (value === "invalid") return [`失效:${plan}`, "bad"];
    if (value === "alive") return [`正常:${plan}`, plan === "PLUS" ? "ok" : "warn"];
    return [`未检测:${plan}`, "info"];
  };
  const percentValue = (value) => {
    if (value === null || value === undefined || value === "") return null;
    const number = Number(value);
    return Number.isFinite(number) ? Math.max(0, Math.min(100, number)) : null;
  };
  const quotaCell = (value) => {
    const percent = percentValue(value);
    if (percent === null) return '<span class="plus-quota-unknown">未获取</span>';
    const label = Number.isInteger(percent) ? String(percent) : percent.toFixed(1);
    const tone = percent <= 20 ? "low" : percent <= 50 ? "medium" : "good";
    return `<div class="plus-quota-cell ${tone}"><strong>${label}%</strong><span><i style="width:${percent}%"></i></span></div>`;
  };
  const quotaRefreshCell = (item) => {
    const five = timeText(item?.codex_5h_reset_at);
    const seven = timeText(item?.codex_7d_reset_at);
    const checked = timeText(item?.codex_usage_checked_at);
    const error = String(item?.codex_usage_error || "").trim();
    if (five === "—" && seven === "—" && checked === "—") return `<span class="plus-quota-unknown"${error ? ` title="${escapeHTML(error)}"` : ""}>${error ? "更新失败" : "未获取"}</span>`;
    return `<div class="plus-quota-refresh"${error ? ` title="${escapeHTML(error)}"` : ""}><span>5H ${escapeHTML(five)}</span><span>7D ${escapeHTML(seven)}</span><small>${error ? "上次结果（本次更新失败）" : "检测"} ${escapeHTML(checked)}</small></div>`;
  };
  async function request(url) {
    const response = await fetch(url, {cache:"no-store"});
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.detail || data.message || `请求失败（${response.status}）`);
    return data;
  }
  async function post(url, body) {
    const response = await fetch(url, {method:"POST", cache:"no-store", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body)});
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.detail || data.message || `请求失败（${response.status}）`);
    return data;
  }
  async function copyText(value) {
    if (navigator.clipboard?.writeText) {
      try { await navigator.clipboard.writeText(value); return; } catch (_) { /* fallback */ }
    }
    const textarea=document.createElement("textarea"); textarea.value=value; textarea.setAttribute("readonly",""); textarea.style.position="fixed"; textarea.style.opacity="0";
    document.body.appendChild(textarea); textarea.select(); const copied=document.execCommand("copy"); textarea.remove();
    if (!copied) throw new Error("浏览器未允许访问剪贴板");
  }
  async function waitForJob(path, jobId, label) {
    const deadline=Date.now()+4*60*1000;
    while(Date.now()<deadline){ const data=await request(path); const job=data.job||null; if(!job||String(job.job_id||"")!==jobId) throw new Error(`${label}任务状态已丢失`); if(["completed","failed","stopped"].includes(String(job.status||""))) return job; await sleep(1000); }
    throw new Error(`${label}等待超时`);
  }
  function syncSelection() {
    const count = state.selected.size;
    byId("sold-library-selected-count").textContent = `已选 ${count.toLocaleString("zh-CN")} 个`;
    byId("sold-library-export-at").disabled = count === 0;
    byId("sold-library-export-security").disabled = count === 0;
    const pageSelected = state.pageKeys.filter((key) => state.selected.has(key)).length;
    const all = state.pageKeys.length > 0 && pageSelected === state.pageKeys.length;
    const checkbox = byId("sold-library-select-page");
    checkbox.checked = all;
    checkbox.indeterminate = pageSelected > 0 && !all;
  }
  async function exportSelected(format) {
    const response = await fetch("/api/one-stop/library/export", {
      method:"POST", cache:"no-store", headers:{"Content-Type":"application/json"},
      body:JSON.stringify({keys:[...state.selected], format, library:"sold"}),
    });
    if (!response.ok) {
      const data = await response.json().catch(() => ({}));
      throw new Error(data.detail || `导出失败（${response.status}）`);
    }
    const blob = await response.blob();
    const disposition = response.headers.get("Content-Disposition") || "";
    const matched = disposition.match(/filename="?([^";]+)"?/i);
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = matched?.[1] || (format === "at" ? "sold-access-tokens.txt" : "sold-accounts-password-2fa.txt");
    document.body.appendChild(link); link.click(); link.remove(); URL.revokeObjectURL(link.href);
  }
  function render(data) {
    const rows = Array.isArray(data.items) ? data.items : [];
    state.total = Number(data.total || 0);
    state.pageKeys = rows.map((item) => String(item.delete_key || "")).filter(Boolean);
    byId("sold-library-count").textContent = `${state.total.toLocaleString("zh-CN")} 个账号`;
    const start = (state.page - 1) * state.pageSize;
    byId("sold-library-rows").innerHTML = rows.length ? rows.map((item, index) => {
      const key = escapeHTML(item.delete_key || "");
      const email = escapeHTML(item.email || "");
      const health = healthText(item);
      const accountDisabled = !item.account_present || !item.delete_key;
      const copyDisabled = accountDisabled || !item.has_password || !item.has_totp;
      const smsRecorded = item.sms_recorded === true;
      return `<tr>
        <td><input type="checkbox" data-sold-select="${key}" aria-label="勾选 ${email}" ${state.selected.has(String(item.delete_key || "")) ? "checked" : ""}></td>
        <td>${start + index + 1}</td><td><span class="plus-library-email">${email}</span></td>
        <td><span class="plus-library-status ${health[1]}"${health[2] ? ` title="${escapeHTML(health[2])}"` : ""}>${escapeHTML(health[0])}</span></td>
        <td>${escapeHTML(timeText(item.registered_at))}</td><td>${escapeHTML(timeText(item.sold_at))}</td>
        <td>${quotaCell(item.codex_5h_remaining_percent)}</td><td>${quotaCell(item.codex_7d_remaining_percent)}</td><td>${quotaRefreshCell(item)}</td>
        <td><div class="plus-library-actions">
          <button class="btn ${smsRecorded ? "ok" : ""}" type="button" data-sold-action="sms-status" data-account-key="${key}" data-account-email="${email}" data-sms-recorded="${smsRecorded ? "1" : "0"}" title="仅作为手工记录，不会调用接码服务">${smsRecorded ? "已接码" : "未接码"}</button>
          <button class="btn" type="button" data-sold-action="copy" data-account-key="${key}" data-account-email="${email}" ${copyDisabled ? "disabled" : ""} title="复制账号----密码----2FA">复制</button>
          <button class="btn" type="button" data-sold-action="check" data-account-key="${key}" data-account-email="${email}" ${accountDisabled ? "disabled" : ""} title="依次测活并检测当前套餐">测套餐</button>
          <button class="btn danger" type="button" data-sold-action="delete" data-account-key="${key}" data-account-email="${email}" ${!item.delete_key ? "disabled" : ""} title="永久删除这个账号">删除</button>
        </div></td>
      </tr>`;
    }).join("") : `<tr><td colspan="10" class="empty">${state.query ? "没有匹配的已售账号" : "已售账号库目前为空"}</td></tr>`;
    const pages = Math.max(1, Math.ceil(state.total / state.pageSize));
    byId("sold-library-page-info").textContent = `第 ${state.page} / ${pages} 页 · 共 ${state.total.toLocaleString("zh-CN")} 个`;
    byId("sold-library-prev").disabled = state.page <= 1;
    byId("sold-library-next").disabled = state.page >= pages;
    syncSelection();
  }
  async function toggleSmsStatus(button,key){const checked=button.dataset.smsRecorded!=="1";button.textContent="保存中…";await post("/api/one-stop/plus-library/sms-status",{key,checked});button.dataset.smsRecorded=checked?"1":"0";button.textContent=checked?"已接码":"未接码";button.classList.toggle("ok",checked);}
  async function copyCredentials(button,key){button.textContent="读取中…";const data=await post("/api/accounts/credential-field",{key,field:"security_line"});const value=String(data.value||"");if(!value)throw new Error("该账号缺少账号、密码或 2FA");await copyText(value);button.textContent="已复制";await sleep(1200);}
  async function checkAccount(button,key){button.textContent="正在测活…";const health=await post("/api/accounts/health-check/one",{key});const healthId=String(health.job?.job_id||"");if(!healthId)throw new Error("测活任务未创建");await waitForJob("/api/accounts/health-check/progress",healthId,"测活");button.textContent="正在测套餐…";const plan=await post("/api/accounts/plan-check/one",{key});const planId=String(plan.job?.job_id||"");if(!planId)throw new Error("套餐检测任务未创建");const job=await waitForJob("/api/accounts/plan-check/progress",planId,"套餐检测");if(Number(job.failed||0)>0){const failed=[...(Array.isArray(job.items)?job.items:[])].reverse().find((item)=>item?.status==="failed");throw new Error(failed?.error||"套餐检测失败");}button.textContent="检测完成";await load();await sleep(1000);}
  async function deleteAccount(button,key,email){if(!window.confirm(`确定永久删除 ${email||"这个账号"}？\n\n账号、密码、2FA、Token 会从账号库删除，此操作不可恢复。`))return false;button.textContent="正在删除…";await post("/api/one-stop/plus-library/delete",{key});state.selected.delete(key);if(state.page>1&&state.total-1<=(state.page-1)*state.pageSize)state.page-=1;await load();return true;}
  async function load() {
    if (state.loading || byId("tab-sold-library").hidden) return;
    state.loading = true; byId("sold-library-refresh").disabled = true;
    try {
      const params = new URLSearchParams({page:String(state.page), page_size:String(state.pageSize)});
      if (state.query) params.set("q", state.query);
      render(await request(`/api/one-stop/sold-library?${params}`));
      byId("sold-library-error").hidden = true;
    } catch (error) {
      byId("sold-library-error").textContent = error.message || String(error);
      byId("sold-library-error").hidden = false;
    } finally { state.loading = false; byId("sold-library-refresh").disabled = false; }
  }
  byId("sold-library-rows").addEventListener("change", (event) => {
    const input = event.target.closest("[data-sold-select]"); if (!input) return;
    const key = String(input.dataset.soldSelect || "");
    if (input.checked) state.selected.add(key); else state.selected.delete(key);
    syncSelection();
  });
  byId("sold-library-rows").addEventListener("click", async (event) => {
    const button=event.target.closest("[data-sold-action]"); if(!button||button.disabled)return;
    const action=button.dataset.soldAction; const key=String(button.dataset.accountKey||""); const email=String(button.dataset.accountEmail||""); const quick=action==="sms-status";
    if(!key||!["sms-status","copy","check","delete"].includes(action)||(state.actionBusy&&!quick))return;
    const original=button.textContent; if(!quick)state.actionBusy=true; button.disabled=true;
    try{if(action==="sms-status")await toggleSmsStatus(button,key);else if(action==="copy")await copyCredentials(button,key);else if(action==="check")await checkAccount(button,key);else if(!await deleteAccount(button,key,email))return;}
    catch(error){window.alert(`${action==="sms-status"?"接码记录":action==="copy"?"复制":action==="check"?"检测":"删除"}失败：${error.message||error}`);if(!quick&&action!=="copy")await load();}
    finally{if(!quick)state.actionBusy=false;if(button.isConnected){if(quick)button.disabled=false;else{button.textContent=original;button.disabled=false;}}}
  });
  byId("sold-library-select-page").addEventListener("change", (event) => {
    for (const key of state.pageKeys) { if (event.target.checked) state.selected.add(key); else state.selected.delete(key); }
    for (const input of document.querySelectorAll("[data-sold-select]")) input.checked = event.target.checked;
    syncSelection();
  });
  byId("sold-library-search-form").addEventListener("submit", (event) => {event.preventDefault(); state.query=byId("sold-library-search").value.trim(); state.page=1; load();});
  byId("sold-library-refresh").addEventListener("click", load);
  byId("sold-library-export-at").addEventListener("click", () => exportSelected("at").catch((error) => window.alert(`导出失败：${error.message || error}`)));
  byId("sold-library-export-security").addEventListener("click", () => exportSelected("security").catch((error) => window.alert(`导出失败：${error.message || error}`)));
  byId("sold-library-prev").addEventListener("click", () => {if(state.page>1){state.page-=1;load();}});
  byId("sold-library-next").addEventListener("click", () => {if(state.page*state.pageSize<state.total){state.page+=1;load();}});
  window.soldLibraryPage = {activate(){load();}, refresh:load};
})();
