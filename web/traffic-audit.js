(() => {
  "use strict";

  let busy = false;
  let settingsInitialized = false;

  function bytes(value) {
    let amount = Number(value);
    if (!Number.isFinite(amount) || amount < 0) return "—";
    const units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let index = 0;
    while (amount >= 1024 && index < units.length - 1) {
      amount /= 1024;
      index += 1;
    }
    const digits = index === 0 ? 0 : amount >= 100 ? 0 : amount >= 10 ? 1 : 2;
    return `${amount.toFixed(digits)} ${units[index]}`;
  }

  function percent(value) {
    const number = Number(value);
    return Number.isFinite(number) ? `${(number * 100).toFixed(number ? 1 : 0)}%` : "0%";
  }

  function localTime(value) {
    if (!value) return "—";
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString("zh-CN", {hour12: false});
  }

  function routeBadge(item) {
    const route = item.current_route || "direct";
    const history = Object.entries(item.route_breakdown || {})
      .filter(([, usage]) => Number(usage.requests || 0) > 0)
      .map(([name, usage]) => {
        const labels = {proxy: "代理", direct: "直连", external: "外部", local: "本机"};
        return `${labels[name] || name} ${bytes(usage.total_bytes)}`;
      }).join(" · ");
    return `<span class="traffic-route ${esc(route)}">${esc(item.current_route_label || route)}</span>` +
      (history ? `<small class="traffic-route-history">实测：${esc(history)}</small>` : "");
  }

  function totalText(item) {
    if (item.measurement === "external_unmeasured") return "外部不可计量";
    if (item.measurement === "local_not_billed") return "本机不计费";
    const value = bytes(item.total_bytes);
    return item.measurement === "partial" ? `${value}（部分）` : value;
  }

  function renderSummary(data) {
    const totals = data.totals || {};
    const proxy = totals.proxy || {};
    const direct = totals.direct || {};
    const all = totals.all || {};
    const top = data.top_proxy_feature;
    $("traffic-summary").innerHTML = `
      <div class="traffic-summary-card is-proxy"><span>代理正文</span><strong>${esc(bytes(proxy.total_bytes))}</strong><small>上行 ${esc(bytes(proxy.upload_bytes))} · 下行 ${esc(bytes(proxy.download_bytes))}</small></div>
      <div class="traffic-summary-card is-direct"><span>直连正文</span><strong>${esc(bytes(direct.total_bytes))}</strong><small>上行 ${esc(bytes(direct.upload_bytes))} · 下行 ${esc(bytes(direct.download_bytes))}</small></div>
      <div class="traffic-summary-card"><span>代理请求 / 失败</span><strong>${Number(proxy.requests || 0)} / ${Number(proxy.failed_requests || 0)}</strong><small>失败率 ${esc(percent(proxy.failure_rate))}</small></div>
      <div class="traffic-summary-card ${Number(all.unmeasured_requests || 0) ? "is-warning" : ""}"><span>未计量请求</span><strong>${Number(all.unmeasured_requests || 0)}</strong><small>响应中断或外部进程不会产生完整字节数</small></div>
      <div class="traffic-summary-card is-top"><span>代理消耗最高</span><strong>${top ? esc(top.label) : "尚无数据"}</strong><small>${top ? esc(bytes(top.total_bytes)) : "开始任务后自动统计"}</small></div>`;
  }

  function renderFeatures(data) {
    const topBytes = Number(data.top_proxy_feature?.total_bytes || 0);
    const rows = (data.features || []).map((item) => {
      const proxyBytes = Number(item.route_breakdown?.proxy?.total_bytes || 0);
      const isTop = topBytes > 0 && proxyBytes === topBytes;
      const anomaly = (item.anomalies || []).map(text => `<span class="traffic-anomaly">${esc(text)}</span>`).join("");
      return `<tr class="${isTop ? "traffic-top-row" : ""}">
        <td><strong>${esc(item.label)}</strong><small class="traffic-feature-note">${esc(item.description)}</small>${anomaly}</td>
        <td>${routeBadge(item)}</td>
        <td class="traffic-number">${Number(item.requests || 0)}<small>${Number(item.unmeasured_requests || 0) ? `未计量 ${Number(item.unmeasured_requests)}` : ""}</small></td>
        <td class="traffic-number">${esc(bytes(item.upload_bytes))}</td>
        <td class="traffic-number">${esc(bytes(item.download_bytes))}</td>
        <td class="traffic-number"><strong>${esc(totalText(item))}</strong></td>
        <td class="traffic-number ${Number(item.failed_requests || 0) ? "traffic-failed" : ""}">${Number(item.failed_requests || 0)}<small>${Number(item.requests || 0) ? percent(item.failure_rate) : ""}</small></td>
        <td>${esc(localTime(item.last_at))}</td>
      </tr>`;
    });
    $("traffic-feature-rows").innerHTML = rows.length
      ? rows.join("")
      : '<tr><td colspan="8" class="empty">暂无功能分类。</td></tr>';
  }

  function renderWarnings(data) {
    const warnings = data.warnings || [];
    const box = $("traffic-warnings");
    box.hidden = !warnings.length;
    box.innerHTML = warnings.map(text => `<p>${esc(text)}</p>`).join("");
  }

  function renderDiagnosis(data) {
    const proxy = data.totals?.proxy || {};
    const settings = data.settings || {};
    const breaker = data.traffic_breaker || {};
    const advice = [];
    if (breaker.tripped) advice.push(`流量保护已触发：${breaker.reason || "所有新任务已停止"}`);
    if (data.top_proxy_feature) {
      advice.push(`代理正文消耗最高：${data.top_proxy_feature.label}（${bytes(data.top_proxy_feature.total_bytes)}）。`);
    } else {
      advice.push("当前还没有观测到代理请求；运行任务后会自动定位最高消耗功能。");
    }
    if (Number(proxy.requests || 0) >= 5 && Number(proxy.failure_rate || 0) >= 0.2) {
      advice.push(`代理失败率为 ${percent(proxy.failure_rate)}，建议先检查线路质量，失败重试会重复消耗流量。`);
    } else {
      advice.push(`代理失败率 ${percent(proxy.failure_rate)}，共 ${Number(proxy.requests || 0)} 次请求。`);
    }
    if (!settings.economy_mode) advice.push("省流模式当前关闭，开启后会减少非必要出口探测并限制代理失败重试。");
    if (Number(settings.economy_proxy_retries || 0) > 2) advice.push("代理重试预算高于 2；线路不稳定时会明显放大消耗。");
    if (Number(data.totals?.all?.unmeasured_requests || 0)) advice.push("存在未计量请求，当前正文统计可能低估实际消耗。");
    advice.push("浏览器页面发生在独立进程，无法从面板读取准确字节；若账单差距很大，请重点核对这一项。");
    $("traffic-diagnosis").innerHTML = `<ol>${advice.map(item => `<li>${esc(item)}</li>`).join("")}</ol>`;
  }

  function fillSettings(settings, force = false) {
    if (settingsInitialized && !force) return;
    $("traffic-proxy-enabled").value = settings.proxy_enabled ? "1" : "0";
    $("traffic-proxy-country").value = settings.proxy_country || "";
    $("traffic-economy-mode").value = settings.economy_mode ? "1" : "0";
    $("traffic-proxy-retries").value = Number(settings.economy_proxy_retries ?? 2);
    settingsInitialized = true;
  }

  function render(data, forceSettings = false) {
    renderSummary(data);
    renderFeatures(data);
    renderWarnings(data);
    renderDiagnosis(data);
    fillSettings(data.settings || {}, forceSettings);
    const settings = data.settings || {};
    const proxyState = $("traffic-proxy-state");
    proxyState.textContent = settings.proxy_enabled
      ? `代理已启用 · ${Number(settings.proxy_count || 0)} 条`
      : "当前直连";
    proxyState.className = `pill ${settings.proxy_enabled ? (settings.proxy_ready ? "ok" : "bad") : "info"}`;
    $("traffic-audit-period").textContent = `统计起点 ${localTime(data.started_at)} · 最后活动 ${localTime(data.updated_at)}`;
  }

  async function load(forceSettings = false) {
    if (busy) return;
    busy = true;
    $("traffic-audit-error").hidden = true;
    try {
      const data = await api("/api/network/usage");
      render(data, forceSettings);
    } catch (error) {
      $("traffic-audit-error").textContent = error.message;
      $("traffic-audit-error").hidden = false;
    } finally {
      busy = false;
    }
  }

  $("btn-traffic-refresh").addEventListener("click", () => load(false));

  $("btn-traffic-reset").addEventListener("click", async () => {
    if (!confirm("确定清空本程序的流量审计数据？")) return;
    const button = $("btn-traffic-reset");
    button.disabled = true;
    try {
      const data = await api("/api/network/usage/reset", {method: "POST"});
      render(data, false);
    } catch (error) {
      $("traffic-audit-error").textContent = error.message;
      $("traffic-audit-error").hidden = false;
    } finally {
      button.disabled = false;
    }
  });

  $("btn-traffic-save").addEventListener("click", async () => {
    const button = $("btn-traffic-save");
    button.disabled = true;
    $("traffic-settings-hint").textContent = "";
    try {
      const data = await api("/api/network/settings", {
        method: "PUT",
        body: {
          proxy_enabled: $("traffic-proxy-enabled").value === "1",
          proxy_mode: "country_pool",
          proxy_country: $("traffic-proxy-country").value.trim().toUpperCase(),
          economy_mode: $("traffic-economy-mode").value === "1",
          economy_proxy_retries: Number($("traffic-proxy-retries").value || 0),
        },
      });
      settingsInitialized = false;
      render(data, true);
      $("traffic-settings-hint").textContent = "已保存；新请求和新任务将使用这组设置。";
      if (typeof loadProxies === "function") loadProxies();
    } catch (error) {
      $("traffic-settings-hint").textContent = error.message;
    } finally {
      button.disabled = false;
    }
  });

  window.setInterval(() => {
    if ($("traffic-auto-refresh").checked && !$("tab-traffic-audit").hidden) load(false);
  }, 5000);

  window.trafficAuditPage = {activate: () => load(!settingsInitialized)};
})();
