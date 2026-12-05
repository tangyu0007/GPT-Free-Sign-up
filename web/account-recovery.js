(() => {
  "use strict";
  const profileDialog = $("account-profile-dialog"), profileForm = $("account-profile-form");
  let profileSaving = false, profileLoading = false, profileTargets = [];
  function registrationTestRandom(limit) {
    const ceiling = Math.floor(0x100000000 / limit) * limit;
    const buffer = new Uint32Array(1);
    do { crypto.getRandomValues(buffer); } while (buffer[0] >= ceiling);
    return buffer[0] % limit;
  }
  function createRegistrationTestProfiles(keys) {
    const firstNames = "Alex Avery Blake Casey Cameron Charlie Dakota Drew Dylan Elliot Emerson Finley Hayden Jamie Jordan Kendall Logan Morgan Parker Peyton Quinn Reese Riley Robin Rowan Sam Sawyer Skyler Taylor Tyler Adrian Bailey Blair Ellis Evan Frankie Harper Jesse Julian Lane Leslie Micah Noel Remy River Sage Spencer Sydney".split(" ");
    const lastNames = "Adams Allen Baker Barnes Bell Bennett Brooks Brown Carter Clark Collins Cooper Davis Edwards Evans Fisher Foster Garcia Gray Green Hall Harris Hayes Hill Howard Hughes Jackson James Kelly King Lee Lewis Miller Mitchell Moore Morgan Morris Nelson Parker Perry Reed Richardson Roberts Robinson Scott Smith Turner Walker".split(" ");
    const pairCount = firstNames.length * lastNames.length;
    const namesLeft = pairCount * (firstNames.length + 1);
    if (keys.length > namesLeft) throw new Error(`一次最多处理 ${namesLeft} 个账号，请先完成一批后再继续。`);
    const names = new Map();
    let remaining = namesLeft;
    const today = new Date();
    return keys.map(key => {
      const chosen = registrationTestRandom(remaining);
      const nameIndex = names.get(chosen) ?? chosen;
      names.set(chosen, names.get(remaining - 1) ?? remaining - 1);
      remaining -= 1;
      const middleIndex = Math.floor(nameIndex / pairCount);
      const pairIndex = nameIndex % pairCount;
      const nameParts = [firstNames[Math.floor(pairIndex / lastNames.length)]];
      if (middleIndex) nameParts.push(firstNames[middleIndex - 1]);
      nameParts.push(lastNames[pairIndex % lastNames.length]);
      const age = 18 + registrationTestRandom(43);
      const month = 1 + registrationTestRandom(12);
      const day = 1 + registrationTestRandom(28);
      const birthdayPending = month > today.getMonth() + 1 || (month === today.getMonth() + 1 && day > today.getDate());
      const year = today.getFullYear() - age - Number(birthdayPending);
      return {
        key,
        name: nameParts.join(" "),
        birthdate: `${year}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}`,
      };
    });
  }
  function updateProfileDialog() {
    const count = profileTargets.length;
    if (profileLoading) {
      $("profile-target-summary").textContent = "正在统计所有需要补全资料的账号…";
    } else if (count) {
      $("profile-target-summary").textContent = `检测到 ${count} 个需要补全资料的账号。将为每个账号分别生成不同测试姓名和 18–60 岁生日，并一次性保存。`;
    } else {
      $("profile-target-summary").textContent = "当前没有需要补全资料的账号。";
    }
    $("profile-save").disabled = profileSaving || profileLoading || !count;
    $("profile-save").textContent = profileSaving ? "正在为全部账号生成并保存…" : `生成并保存全部测试资料${count ? `（${count}）` : ""}`;
  }
  async function refreshProfileTargets() {
    profileLoading = true;
    updateProfileDialog();
    try {
      const data = await api("/api/accounts/profile-targets");
      profileTargets = Array.isArray(data.items) ? data.items.filter(item => item && item.key) : [];
      return profileTargets;
    } finally {
      profileLoading = false;
      updateProfileDialog();
    }
  }
  document.addEventListener("click", async event => {
    const identityRetryButton = event.target.closest('[data-recovery-action="retry-identity"]');
    if (identityRetryButton) {
      if (!confirm("请确认你已在官方页面完成所需身份验证。系统会把原账号重新交给副线程核实，并继续补密码、会话和 TOTP。")) return;
      const originalText = identityRetryButton.textContent;
      identityRetryButton.disabled = true;
      identityRetryButton.textContent = "正在重新排队…";
      try {
        await api("/api/accounts/retry-auto-recovery", {
          method: "POST",
          body: {email: identityRetryButton.dataset.email || ""},
        });
        await Promise.all([loadAccounts(), refreshStatus()]);
      } catch (error) {
        alert(error.message);
      } finally {
        if (identityRetryButton.isConnected) {
          identityRetryButton.disabled = false;
          identityRetryButton.textContent = originalText;
        }
      }
      return;
    }
    const profileButton = event.target.closest('[data-recovery-action="profile"]');
    if (profileButton) {
      profileForm.reset();
      profileTargets = [];
      $("profile-error").hidden = true;
      profileDialog.showModal();
      updateProfileDialog();
      try {
        await refreshProfileTargets();
        if (profileTargets.length) $("profile-save").focus();
      } catch (error) {
        $("profile-error").textContent = error.message;
        $("profile-error").hidden = false;
      }
      return;
    }
    const button = event.target.closest('[data-recovery-action="accounts"]');
    if (!button) return;
    $("q-accounts").value = button.dataset.email;
    setAccountStatus("");
    accountPage = 1;
    document.querySelector('nav button[data-tab="accounts"]').click();
  });
  profileForm.addEventListener("submit", async event => {
    event.preventDefault();
    if (profileSaving || !profileForm.reportValidity()) return;
    profileSaving = true;
    $("profile-save").disabled = true;
    profileDialog.querySelector("[data-close-dialog]").disabled = true;
    $("profile-error").hidden = true;
    updateProfileDialog();
    try {
      await refreshProfileTargets();
      if (!profileTargets.length) return;
      const profiles = createRegistrationTestProfiles(profileTargets.map(item => item.key));
      await api("/api/accounts/test-profiles", {method: "PUT", body: {
        profiles,
        test_confirmed: true,
      }});
      profileDialog.close();
      profileForm.reset();
      await Promise.all([loadAccounts(), refreshStatus()]);
    } catch (error) {
      $("profile-error").textContent = error.message;
      $("profile-error").hidden = false;
    } finally {
      profileSaving = false;
      updateProfileDialog();
      profileDialog.querySelector("[data-close-dialog]").disabled = false;
    }
  });
  profileDialog.addEventListener("cancel", event => { if (profileSaving) event.preventDefault(); });
  profileDialog.addEventListener("close", () => {
    if (!profileSaving) {
      profileForm.reset();
      profileTargets = [];
      updateProfileDialog();
    }
  });
  window.accountRecoveryUI = {};
})();
