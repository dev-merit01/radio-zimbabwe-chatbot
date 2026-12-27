"use strict";
(() => {
  const $ = (id) => document.getElementById(id);
  // Capture image errors from both the initial page and refreshed dashboard panels.
  const restoreStationLogo = (logo) => {
    if (!(logo instanceof HTMLImageElement)) return;
    const fallback = logo.dataset.logoFallback;
    if (fallback && logo.getAttribute("src") !== fallback) logo.src = fallback;
  };
  document.addEventListener("error", (event) => restoreStationLogo(event.target), true);
  for (const logo of document.querySelectorAll("img[data-logo-fallback]")) {
    if (logo.complete && logo.naturalWidth === 0) restoreStationLogo(logo);
  }
  const managerStudio = document.body.hasAttribute("data-manager-studio");
  const stationAdmin = document.body.hasAttribute("data-station-admin");
  const stationId = document.body.dataset.activeStation;
  const editor = document.getElementById("scoped-eligible-editor");
  const esc = (v) =>
    String(v ?? "").replace(
      /[&<>"']/g,
      (c) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[c],
    );
  const num = (v) => Number(v || 0).toLocaleString();
  let reader, toastTimer;
  let liveSearchTimer, eligibleSearchTimer, proposalSearchTimer;
  let eligibleSearchSequence = 0, proposalSearchSequence = 0;
  let catalogueYear = "";
  let writeInsOnly = false;
  let catalogueCollection = new URLSearchParams(location.search).get("collection") === "videos" ? "videos" : "music";
  const catalogueTabs = () => '<nav class="catalogue-tabs" aria-label="Catalogue type">' +
    [["music", "Music"], ["videos", "Videos"]].map(([key, label]) =>
      '<button type="button" data-collection="' + key + '"' + (key === catalogueCollection ? ' aria-current="page"' : '') + '>' + label + '</button>'
    ).join("") + '</nav>';
  let unassignedPage = 1;
  let recoveryRunning = false;
  let recoveryPreview = null;
  async function scanHeld(apply, suggestionsOnly = false) {
    if (recoveryRunning) return;
    recoveryRunning = true;
    let through = apply ? recoveryPreview?.through_id : null;
    let cursor = null;
    const totals = {};
    let assessed = 0;
    const station = stationId;
    if (!apply) recoveryPreview = null;
    try {
      do {
        if (stationId !== station) throw new Error("Station changed. Run a fresh preview.");
        const batch = await api("workspace/unassigned/recover", {apply, through_id: through, cursor, suggestions_only: suggestionsOnly});
        through = batch.through_id;
        cursor = batch.cursor;
        Object.entries(batch.counts).forEach(([key, n]) => {
          totals[key] = (totals[key] || 0) + n;
          assessed += n;
        });
        const status = document.getElementById("recovery-status");
        if (status) status.textContent = num(assessed) + " messages assessed…";
      } while (cursor);
      recoveryPreview = apply ? null : {through_id: through};
      await render();
      modal(apply ? "Recovery results" : "Recovery preview",
        '<p>' + num(assessed) + ' messages assessed.</p>' +
        Object.entries(totals).map(([key, n]) => '<p>' + esc(key.replaceAll("_", " ")) +
          ': <strong>' + num(n) + '</strong></p>').join("") +
        (!apply && totals.strong_match ? '<p>Send the clear RZIM50 matches through the normal voting rules?</p>' : ''),
        !apply && totals.strong_match ? async () => ({afterSave: () => scanHeld(true, suggestionsOnly).catch(err => toast(err.message))}) : null);
    } finally {
      recoveryRunning = false;
    }
  }

  async function previewNfm50(throughId = null) {
    if (recoveryRunning) return;
    recoveryRunning = true;
    const station = stationId;
    const totals = {}, exclusions = {}, songs = {};
    let assessed = 0, votes = 0;
    const status = (text) => {
      const el = document.getElementById("nfm50-recovery-status");
      if (el) el.textContent = text;
    };
    try {
      status("Preparing the recovery preview…");
      const plan = await api("workspace/unassigned/nfm50-preview", {through_id: throughId});
      for (const day of plan.days) {
        if (stationId !== station) throw new Error("Station changed. Start a new preview.");
        const slice = await api("workspace/unassigned/nfm50-preview", {token: plan.token, day});
        assessed += slice.assessed;
        votes += slice.votes;
        for (const [key, n] of Object.entries(slice.counts)) totals[key] = (totals[key] || 0) + n;
        for (const [key, n] of Object.entries(slice.exclusions)) exclusions[key] = (exclusions[key] || 0) + n;
        for (const song of slice.songs) {
          if (!songs[song.id]) songs[song.id] = {...song, votes: 0};
          songs[song.id].votes += song.votes;
        }
        status(num(assessed) + " of " + num(plan.messages) + " messages assessed; " + num(votes) + " proposed votes. No votes applied.");
      }
      const results = Object.values(songs).sort((a,b) => b.votes-a.votes);
      const labels = {
        recoverable: "Fully recoverable messages",
        partially_recoverable: "Partially recoverable messages",
        unmatched_or_ambiguous: "Unmatched / ambiguous messages",
        no_new_eligible_votes: "Messages with no additional eligible votes",
        outside_voting_window_or_other_show: "Outside voting window or explicitly for another show",
        already_processed: "Already processed",
        blocked_flagged_or_unknown_sender: "Blocked, flagged or unidentified senders",
        repeat_song: "Repeat song votes excluded",
        daily_limit: "Daily limit exclusions",
        edition_ineligible: "Ineligible songs"
      };
      const summary = (obj) => Object.entries(obj).map(([key,n]) => '<p>' + esc(labels[key] || key) + ': <strong>' + num(n) + '</strong></p>').join("");
      status("Preview complete. " + num(votes) + " proposed votes; no votes applied.");
      modal("National FM Top 50 recovery preview",
        '<p><strong>' + num(assessed) + '</strong> of ' + num(plan.messages) + ' held messages assessed through receipt ' + num(plan.through_id) +
        '. <strong>' + num(votes) + '</strong> additional votes proposed, maximum ' + num(plan.daily_limit) + ' distinct songs per listener per day.</p>' +
        '<p>Read-only preview. Existing votes and review records have not changed. New arrivals are excluded. Applying rechecks each receipt against the current catalogue, existing ballots and the daily limit.</p>' +
        summary(totals) + summary(exclusions) +
        '<h3>Proposed votes by song</h3>' +
        table(["Song", "Additional votes"], results.map(song => '<tr><td>' + esc(song.title) + ' — ' + esc(song.artist) + '</td><td>' + num(song.votes) + '</td></tr>')),
        votes ? async () => {
          if (stationId !== station) throw new Error("Station changed. Start a new preview.");
          let applied = 0, processed = 0;
          for (const day of plan.days) {
            const slice = await api("workspace/unassigned/nfm50-preview", {token: plan.token, day, apply: true});
            applied += slice.votes;
            processed += (slice.counts.recoverable || 0) + (slice.counts.partially_recoverable || 0);
            $("modal-error").textContent = num(applied) + " votes applied so far.";
          }
          return {message: num(applied) + " recovered votes applied from " + num(processed) + " messages."};
        } : null, "Apply eligible recovered votes");
    } catch (error) {
      status("Preview incomplete. No votes applied. " + error.message);
      throw error;
    } finally {
      recoveryRunning = false;
    }
  }

  const receiptDate = new Intl.DateTimeFormat("en-GB", {day: "numeric", month: "short", year: "numeric", timeZone: "Africa/Harare"});
  const receiptTime = new Intl.DateTimeFormat("en-GB", {hour: "2-digit", minute: "2-digit", timeZone: "Africa/Harare"});
  let reportPeriod = "today";
  let powerAnnualReportPeriod = "annual";
  let chartSize = 20, chartPeriod = "weekly";
  const requestedShow = managerStudio ? Number(new URLSearchParams(location.search).get("show")) : null;
  let archiveShowId = null;
  let selectedShowId = requestedShow, showsCache = [], showPolicyEnabled = false, activeVoteMultiplier = 1;
  let lastChartShowId = null;
  let selectedEditionId = null, eligibilityResults = [], eligibilityQuery = "", eligibilitySearched = false;
  let eligibilityCreateDate = null, eligibilityBroadcastDay = null, eligibilityShowName = "";
  let page = "overview",
    pagination = 1,
    query = "",
    generation = 0,
    online = false,
    permissions = {},
    timer;
  const canOpenSection = (section) => !stationAdmin || !["multiplier", "intelligence"].includes(section);
  const adminSections = ["stations", "intelligence", "multiplier", "activity", "connections"];
  const titles = {
    overview: "Voting overview",
    shows: "Chart shows",
    eligibility: "Eligible songs",
    presenters: "Presenter accounts",
    administration: "Admin control",
    stations: "Manage stations",
    incoming: "Incoming votes",
    review: "Review queue",
    catalogue: "Catalogue",
    archives: "Chart archives",
    activity: "Activity log",
    connections: "Connections",
    intelligence: "AI matching intelligence",
    multiplier: "Vote Multiplier",
  };
  async function api(path, data, signal) {
    const headers = stationId ? {"X-AirVote-Station": stationId} : {};
    if (editor) headers["X-AirVote-Show"] = editor.dataset.show;
    const response = await fetch("/api/" + path, {
      headers,
      credentials: "same-origin",
      signal: signal
        ? AbortSignal.any([signal, AbortSignal.timeout(15000)])
        : AbortSignal.timeout(15000),
      ...(data
        ? {
            method: "POST",
            headers: {
              ...headers,
              ...(data instanceof FormData ? {} : {"Content-Type": "application/json"}),
              "X-CSRFToken": $("csrf-token").value,
            },
            body: data instanceof FormData ? data : JSON.stringify(data),
          }
        : {}),
    });
    if (response.status === 401 || response.redirected) {
      location.assign("/accounts/login/");
      throw new Error("Please sign in again.");
    }
    if (response.status === 403) {
      const body = await response.json().catch(() => ({}));
      if (body.code === "NO_STATIONS") location.replace("/");
      throw Object.assign(new Error("Permission Denied"), {status: 403});
    }
    let result;
    try {
      result = await response.json();
    } catch {
      throw new Error(
        "The server returned an unexpected response. Please try again.",
      );
    }
    if (!response.ok) {
      const error = new Error(
        result.error || "The request could not be completed.",
      );
      error.status = response.status;
      throw error;
    }
    return result;
  }
  const senderButton = (item, queue) => item.sender_action
    ? btn(item.sender_action === "block" ? "Block sender" : "Unblock sender", "sender-" + queue, item.id)
    : "";
  const btn = (label, action, id = "") =>
    `<button class="button secondary" data-action="${action}" data-id="${esc(id)}">${esc(label)}</button>`;
  function pendingSongCard(song, canReview) {
    const actions = canReview ? '<div class="row-actions">' +
      btn("Verify song", "verified", song.id) + btn("Merge song", "merge", song.id) +
      btn("Reject song", "rejected", song.id) + btn("Edit song", "edit", song.id) + '</div>' : "";
    return `<article class="workspace-record"><h3>${esc(song.title)}</h3>
      <p>${esc(song.artist)} · Catalogue year ${esc(song.catalogue_year)}</p>
      <small>Song ID: ${esc(song.id)} · Pending${canReview ? " · All-time mapped votes: " + num(song.votes) : ""}</small>
      ${actions}</article>`;
  }
  const table = (headers, rows, mobileCards = false) =>
    `<div class="table-wrap${mobileCards ? " table-wrap--cards" : ""}"><table><thead><tr>${headers.map((h) => `<th scope="col">${h}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`;
  const empty =
    '<div class="empty"><h3>Nothing to show here</h3><p>Records will appear as your station receives and reviews votes.</p></div>';
  function panel(title, body, actions = "") {
    return `<section class="panel"><div class="panel-head"><h2>${esc(title)}</h2>${actions}</div>${body}</section>`;
  }
  function chartMovement(row) {
    const type = row.movement_status || "no_previous";
    const previous = row.previous_rank;
    const delta = row.movement_delta;
    const number = Number.isInteger(delta) ? Math.abs(delta) : 0;
    const label = type === "up" ? "Up " + number + " position" + (number === 1 ? "" : "s")
      : type === "down" ? "Down " + number + " position" + (number === 1 ? "" : "s")
      : type === "same" ? "No change"
      : type === "new" ? "New entry"
      : type === "re_entry" ? "Re-entry"
      : "No previous official chart";
    const symbol = type === "up" ? "↑" : type === "down" ? "↓"
      : type === "same" ? "→" : "";
    const content = type === "up" || type === "down"
      ? symbol + " " + number
      : type === "same" ? symbol + " SAME"
      : type === "new" ? "NEW"
      : type === "re_entry" ? "RE-ENTRY"
      : "—";
    const description = previous != null
      ? label + "; previously position " + previous
      : label;
    return '<span class="chart-movement chart-movement--' +
      esc(type) + '" aria-label="' + esc(description) +
      '" title="' + esc(description) + '">' + esc(content) + '</span>';
  }
  function chartMovementSummary(rows, comparison) {
    const comparisonAvailable = Boolean(comparison?.available);
    const heading = comparisonAvailable
      ? "Compared with " + esc(comparison.label.toLowerCase()) +
        " · " + esc(comparison.chart_date)
      : "No directly preceding published chart available";
    if (!rows.length) return "";
    const counts = {};
    rows.forEach((row) => {
      counts[row.movement_status] = (counts[row.movement_status] || 0) + 1;
    });
    const figures = [
      ["up", "Moving up"], ["down", "Moving down"],
      ["same", "Unchanged"], ["new", "New entries"],
      ["re_entry", "Re-entries"],
    ];
    return '<div class="chart-movement-summary" aria-label="Chart position changes">' +
      '<p class="chart-comparison-caption">' + heading + '</p>' +
      (comparisonAvailable
        ? '<div class="chart-movement-totals">' +
          figures.filter(([status]) => counts[status]).map(([status, label]) =>
            '<span><strong>' + num(counts[status]) + '</strong> ' + esc(label) +
            '</span>'
          ).join("") + '</div>'
        : "") + '</div>';
  }
  let activeCustomCountdown = null;
  function customCountdownTable(custom) {
    if (!custom) return "";
    const actualVotes = (custom.score_basis || "verified") === "verified" && custom.multiplier === 1;
    const basis = custom.score_basis === "chart_score" ? "existing chart scores (including adjustments)" : "verified listener votes";
    const broadcast = custom.score_basis === "broadcast";
    return (broadcast ? "" : '<p class="hint">Custom countdown · First ' + num(custom.pinned_count) +
      ' positions manually ordered; remaining positions follow ' + basis +
      (actualVotes ? '.</p>' : '. Custom points = ' + basis + ' ×' + num(custom.multiplier) + '.</p>')) +
      (custom.missing.length ? '<p role="alert">Pinned recordings no longer available: ' +
        custom.missing.map(esc).join(", ") + '. Review the order before broadcast.</p>' : '') +
      table(["Position", "Song", custom.score_label === "Countdown score" ? "Countdown score" : broadcast || actualVotes ? "Votes" : "Custom points"],
        custom.rows.map(r => '<tr><td class="chart-rank">#' + num(r.rank) + '</td><td><strong>' +
          esc(r.title) + '</strong><br><small>' + esc(r.artists) +
          '</small></td><td class="vote-count">' + num(r.points) + '</td></tr>'));
  }
  function chart(rows, comparison = {}) {
    if (!rows.length) return empty;
    const previousLabel = comparison.label === "Previous annual chart"
      ? "Last year" : "Last week";
    return table(
      ["Position", "Song", "Votes",
        previousLabel, "Movement"],
      rows.map((r) =>
        `<tr><td class="chart-rank">#${num(r.rank)}</td><td><strong>${esc(r.title)}</strong><br><small>${esc(r.artists)}</small></td><td class="vote-count">${num(r.chart_votes ?? r.score ?? r.count)}</td>` +
        '<td class="chart-previous-rank">' +
          (r.previous_rank == null ? '—' : '#' + num(r.previous_rank)) +
          '</td><td>' + chartMovement(r) + '</td></tr>'
      ),
    );
  }
  const pager = (d) =>
    `<div class="table-footer"><span>${num(d.total)} ${d.total === 1 ? "record" : "records"}</span><div class="pagination">${d.page > 1 ? btn("Previous", "previous") : ""}<span>${d.page} / ${d.pages}</span>${d.page < d.pages ? btn("Next", "next") : ""}</div></div>`;
  const search = () =>
    `<form id="search-form" class="toolbar record-search" role="search"><label class="searchbox"><svg aria-hidden="true"><use href="#i-search"></use></svg><input id="live-record-search" type="search" name="q" aria-label="Search records" placeholder="Search as you type…" autocomplete="off" autocapitalize="off" spellcheck="false" maxlength="100" value="${esc(query)}"></label></form>`;
  function enhanceTables() {
    $("page-content").querySelectorAll(".table-wrap").forEach((wrapper) => {
      const contents = wrapper.querySelector("table");
      if (!contents) return;
      if (wrapper.classList.contains("table-wrap--cards")) {
        const headers = Array.from(contents.querySelectorAll("thead th"), (head) => head.textContent.trim());
        contents.querySelectorAll("tbody tr").forEach((row) => {
          Array.from(row.children).forEach((cell, index) => {
            if (cell.tagName === "TD") cell.dataset.label = headers[index] || "Details";
          });
        });
      }
      const scrollable = wrapper.scrollWidth > wrapper.clientWidth + 1;
      wrapper.tabIndex = scrollable ? 0 : -1;
      if (scrollable) {
        wrapper.setAttribute("role", "region");
        const title = wrapper.closest(".panel")?.querySelector(".panel-head h2")?.textContent;
        wrapper.setAttribute("aria-label", (title || "Records") + " table, scroll to see all columns");
      }
    });
  }
  function status(ok) {
    if (!ok) window.dispatchEvent(new Event("airvote-connection-failure"));
    online = ok;
    if (document.body.hasAttribute("data-server-workspace")) {
      if (editor) $("offline-banner").classList.toggle("hidden", ok);
      return;
    }
    $("connection").classList.toggle("offline", !ok);
    $("connection").lastElementChild.textContent = ok ? "Connected" : "Offline";
    $("offline-banner").classList.toggle("hidden", ok);
  }
  async function render(background = false) {
    if ((stationAdmin || managerStudio) && !stationId) return;
    if (document.body.hasAttribute("data-server-workspace") && !editor) return;
    // Focus and caret survive the server-filtered list refreshing.
    const active = document.activeElement;
    const focusState = active && ["live-record-search", "eligible-search-input", "archive-year-search"].includes(active.id)
      ? { id: active.id, start: null, end: null } : null;
    if (focusState) {
      try { focusState.start = active.selectionStart; focusState.end = active.selectionEnd; }
      catch { /* Number inputs have no selection range. */ }
    }
    const current = ++generation;
    reader?.abort();
    reader = new AbortController();
    const read = (path) => api(path, undefined, reader.signal);
    $("page-content").setAttribute("aria-busy", "true");
    clearTimeout(timer);
    try {
      let html = "";
      const showsData = editor ? {shows: [{id: Number(editor.dataset.show), kind: editor.dataset.kind}]} : await read("workspace/shows");
      if (current !== generation) return;
      showsCache = showsData.shows;
      showPolicyEnabled = showsData.require_codes;
      activeVoteMultiplier = showsData.vote_multiplier || 1;
      if (showsData.assignment_required) {
        selectedShowId = null;
        permissions = {};
        $("page-title").textContent = "Awaiting chart-show assignment";
        $("page-description").textContent = "Select a chart show when signing in.";
        $("page-content").innerHTML =
          '<section class="panel"><div class="empty"><h3>No chart show selected</h3>' +
          '<p>Sign out and sign in again using your station credentials. ' +
          'Choose your programme from the Chart show list on the login page.</p>' +
          '<p>Only the selected programme will be available during this session.</p></div></section>';
        status(true);
        $("last-updated").textContent = "Chart-show selection required";
        return;
      }
      if (!showsCache.some((show) => show.id === selectedShowId && (page === "archives" || !show.is_archived)))
        selectedShowId = showsData.presenter_show_id ||
          showsCache.find((show) => show.accepting && show.kind === "year_end")?.id ||
          showsCache.find((show) => show.accepting && show.kind !== "legacy")?.id ||
          showsCache.find((show) => !show.is_archived && show.kind !== "legacy")?.id ||
          showsCache[0]?.id;
      if (page === "eligibility" && showsCache.find((show) => show.id === selectedShowId)?.kind === "legacy")
        selectedShowId = showsCache.find((show) => show.kind !== "legacy")?.id;
      if (page === "eligibility" && !selectedShowId) {
        $("page-content").innerHTML = panel("Eligible songs", "<p>No chart programmes are available at this station.</p>");
        status(true);
        return;
      }
      const selectedShow = showsCache.find((show) => show.id === selectedShowId);
      if (lastChartShowId !== selectedShowId) {
        chartSize = selectedShow?.kind === "legacy" ? 20 : selectedShow?.chart_size || 20;
        chartPeriod = selectedShow?.kind === "year_end" ? "year_end" : "weekly";
        lastChartShowId = selectedShowId;
      }
      const powerAnnual = stationId === "power_fm" && selectedShow?.code === "PFM50" && selectedShow.kind === "year_end";
      const selectedReportPeriod = powerAnnual ? powerAnnualReportPeriod : reportPeriod;
      const overview = editor ? {} : await read("workspace/overview" + (selectedShowId ? "?show_id=" + selectedShowId + (page === "overview" ? "&report_period=" + selectedReportPeriod : "") : ""));
      if (current !== generation) return;
      permissions = overview;
      if ($("nav-pending")) $("nav-pending").textContent = num(overview.pending_songs);
      if (page === "overview") {
        const data = await read(`chart/today?limit=${chartSize}&period=${selectedShow?.kind === "year_end" ? "year_end" : chartPeriod}&show_id=${selectedShowId}`);
        if (current !== generation) return;
        $("page-title").textContent = powerAnnual ? "Power FM Top 50 overview" : titles.overview;
        $("page-description").textContent = powerAnnual ? "Annual countdown standings and listener activity." : "Received votes, verified results and songs waiting for review.";
        activeCustomCountdown = data.custom_countdown || null;
        const periodLabel = overview.report_period === "today" ? "Today" : overview.report_period === "week" ? "Last 7 days" : powerAnnual ? "Annual countdown" : "Current voting period";
        const scopeLabel = selectedShow?.kind === "legacy" ? "Current station" : selectedShow?.name || "Current show";
        const selector = powerAnnual || overview.report_period ? '<label class="toolbar">Reporting period <select id="overview-period">' +
          (powerAnnual ? '<option value="annual"' + (selectedReportPeriod === "annual" ? ' selected' : '') + '>Annual countdown</option>' : '') +
          '<option value="today"' + (selectedReportPeriod === "today" ? ' selected' : '') + '>Today</option>' +
          '<option value="week"' + (selectedReportPeriod === "week" ? ' selected' : '') + '>Last 7 days</option></select></label>' : "";
        const pointsLabel = "Top " + chartSize + " chart points";
        const chartPoints = powerAnnual ? (data.custom_countdown?.rows || data.top100).reduce(
          (sum, row) => sum + (row.points ?? row.chart_votes ?? row.score ?? row.count), 0) : 0;
        html = selector + `<div class="metrics">${[
          ...(powerAnnual ? [[pointsLabel, chartPoints]] : []),
          ["Submissions received", overview.received],
          [powerAnnual ? "Listener votes counted" : "Votes counted", overview.verified_votes],
          ...(overview.vote_multiplier > 1 ? [["Weighted chart points", overview.verified_score]] : []),
          ["Unique listeners", overview.listeners],
          ...(permissions.can_review ? [["Songs awaiting review", overview.pending_songs]] : []),
        ]
          .map(
            ([label, value]) =>
              `<div class="metric"><span class="metric-label">${label}</span><strong class="metric-value">${num(value)}</strong><span class="metric-note">${label === "Songs awaiting review" ? "Current station · all dates" : esc(scopeLabel) + " · " + (label === pointsLabel ? "Annual countdown" : periodLabel)}</span></div>`,
          )
          .join("")}</div>`;
        html +=
          '<div class="content-grid"><div>' +
          panel(
            data.custom_countdown?.score_basis === "broadcast" ? (data.custom_countdown.score_label === "Countdown score" ? "Traffic Weekend Chart Show Top 50" : "National FM Top 50") : data.custom_countdown ? "Custom countdown · Top " + chartSize : chartPeriod === "year_end" ? "Year-to-date Top " + chartSize : "Live weekly Top " + chartSize,
            `<form id="chart-options" class="toolbar"><label>Period <select name="period"><option value="weekly" ${chartPeriod === "weekly" ? "selected" : ""} ${selectedShow?.kind === "year_end" ? "disabled" : ""}>Weekly chart</option><option value="year_end" ${chartPeriod === "year_end" || selectedShow?.kind === "year_end" ? "selected" : ""}>Annual countdown</option></select></label><chart-depth><label>Positions to show <input name="size" type="number" inputmode="numeric" min="1" max="100" required value="${chartSize}"></label></chart-depth><button class="button secondary">Show chart</button></form><p class="hint chart-period-meta">${esc(data.week_start)} to ${esc(data.week_end)}${data.custom_countdown?.score_basis === "broadcast" || data.custom_countdown?.score_basis === "verified" && data.custom_countdown.multiplier === 1 ? "" : " · Votes include any chart adjustments"}</p>` +
              (permissions.is_admin && selectedShow?.kind === "year_end" && data.custom_countdown?.score_basis !== "broadcast" ? btn("Configure custom countdown", "custom-countdown") : "") +
              (data.custom_countdown ? customCountdownTable(data.custom_countdown)
                : chartMovementSummary(data.top100, data.comparison) + chart(data.top100, data.comparison)),
            permissions.can_export !== false ? `<a class="button secondary" href="/api/workspace/export?limit=${chartSize}&period=${chartPeriod}&show_id=${selectedShowId}${data.custom_countdown ? "&custom=1" : ""}">Save ${data.custom_countdown?.score_basis === "broadcast" ? "countdown" : data.custom_countdown ? "custom countdown" : "Excel sheet"}</a>` : "",
          ) +
          '</div><aside class="side-stack"><section class="panel activity-card"><h2>Submission activity</h2><p>Submissions received with a valid chart show code, by day.</p><canvas id="timeline" width="520" height="250" aria-label="Daily vote counts" role="img"></canvas><p id="timeline-summary" class="sr-only"></p></section>' +
          (permissions.can_review
            ? '<section class="review-callout"><h3>' +
              num(overview.pending_songs) +
              (overview.pending_songs === 1 ? " song to review</h3>" : " songs to review</h3>") +
              '<p>Check new entries before they appear on the chart.</p><button class="button secondary" data-page="review">Open review queue</button></section>'
            : '') + '</aside></div>';
      } else if (page === "catalogue" && catalogueCollection === "videos") {
        const response = await fetch("/video-top-50/?view=collection", {signal: reader.signal});
        if (!response.ok) throw new Error("The video catalogue could not load.");
        html = catalogueTabs() + (overview.station === "video_top_50" && (permissions.is_admin || stationAdmin || managerStudio)
          ? '<div class="workspace-tools">' + btn("Register a write-in video", "video-nominee", selectedShowId) + '</div>' : "") + await response.text();
      } else if (["review", "catalogue", "incoming"].includes(page)) {
        const incoming = page === "incoming";
        const d = await read(
          `workspace/${incoming ? "incoming" : "songs"}?status=${page === "review" ? "pending" : "all"}&page=${pagination}&q=${encodeURIComponent(query)}${page === "catalogue" ? "&collection=music&years=1&year=" + encodeURIComponent(catalogueYear) : ""}${incoming ? "&show_id=" + selectedShowId + (writeInsOnly ? "&write_ins=1" : "") : ""}`,
        );
        const musicReadOnly = page === "catalogue" && overview.station === "video_top_50";
        const cardLayout = stationAdmin && page === "review";
        const rows = cardLayout ? d.items.map(song => pendingSongCard(song, permissions.can_review)) : d.items.map((r) =>
          incoming
            ? `<tr><td>${esc(r.text)}${r.verification_status === "video_review" ? "<br><small>Write-in · needs video verification</small>" : ""}</td><td><strong>${esc(r.source_label || r.source || r.channel)}</strong></td><td>${esc(r.listener)}</td><td>${esc(new Date(r.received_at).toLocaleString())}</td>${permissions.can_review ? '<td><div class="row-actions vote-actions">' + btn("Edit", "vote-edit", r.id) + btn("Verify", "vote-verify", r.id) + btn("Reject", "vote-reject", r.id) + btn("Merge", "vote-merge", r.id) + '</div></td>' : ""}</tr>`
            : `<tr><td><strong>${esc(r.title)}</strong><br>${esc(r.artist)}<br><small>Song ID: ${r.id} · Catalogue year ${esc(r.catalogue_year)}</small></td>${permissions.can_review && !musicReadOnly ? `<td>${num(r.votes)}</td>` : ''}<td>${esc(r.status)}</td>${permissions.can_review && !musicReadOnly ? `<td><div class="row-actions">${btn("Edit", "edit", r.id) + (r.status === "verified" ? "" : btn("Verify", "verified", r.id)) + btn("Reject", "rejected", r.id) + btn("Merge", "merge", r.id)}</div></td>` : ''}</tr>`,
        );
        html = panel(
          incoming
            ? "Incoming votes"
            : page === "review"
              ? "Review queue"
              : "Song catalogue",
          (page === "review" && overview.station === "power_fm" && permissions.is_admin ?
            btn("Resolve pending Power FM songs", "power-song-review") + '<p id="power40-status" role="status"></p>' : "") +
          (page === "review" && overview.station === "radio_zimbabwe"
            ? '<p class="hint">AirVote automatically rechecks pending songs every 10 minutes.</p>' : "") +
          (incoming && overview.station === "video_top_50" ? '<label class="toolbar"><input type="checkbox" id="write-ins-only"' + (writeInsOnly ? " checked" : "") + '> Awaiting video verification</label>' : "") +
          search() +
            (page === "catalogue" ? `<label class="toolbar">Catalogue year <select id="catalogue-year"><option value="">All years</option>${d.years.map(year => `<option ${String(year) === catalogueYear ? "selected" : ""}>${esc(year)}</option>`).join("")}</select></label>` : "") +
            (cardLayout && rows.length ? `<div class="pending-song-grid admin-pending-songs">${rows.join("")}</div>` : rows.length
              ? table(
                  incoming
                    ? ["Vote", "Source", "Listener", "Received", ...(permissions.can_review && !musicReadOnly ? ["Actions"] : [])]
                    : ["Song", ...(permissions.can_review && !musicReadOnly ? ["All-time mapped votes"] : []),
                       "Status", ...(permissions.can_review && !musicReadOnly ? ["Actions"] : [])],
                  rows,
                  true,
                )
              : empty) +
            pager(d),
          incoming && permissions.can_record_vote ? btn("Record vote", "record-vote") :
          !incoming && permissions.can_add && !musicReadOnly ? '<div class="row-actions">' + btn("Add song", "add") +
            (page === "catalogue" ? ` <a class="button secondary" href="${stationAdmin ? "/accounts/staff/catalogue/?" : "/accounts/staff/?tab=catalogue&amp;"}station=${encodeURIComponent(overview.station)}&amp;tool=import#import-songs">Import Excel</a>` : "") +
            (page === "catalogue" && overview.station === "central_radio" && (permissions.is_admin || stationAdmin || managerStudio)
            ? '<a class="button secondary" href="/accounts/staff/catalogue/blocks/?station=central_radio">Block songs for Central Radio</a>' : "") + '</div>' : "",
        );
        if (page === "catalogue") html = catalogueTabs() + html;
        window.studioSongs = d.items;
        if (incoming) {
          const channels = await read(
            "workspace/source-analytics?show_id=" + selectedShowId
          );
          if (current !== generation) return;
          html += panel("Voting channels",
            '<p class="hint">All channels contribute to one chart. Received and AI-approved totals are shown here; official rankings also require published eligible songs.</p>' +
            table(["Source", "Received", "AI approved", "Awaiting AI", "Needs review"],
              channels.sources.map(item =>
                '<tr><td><strong>' + esc(item.label) + '</strong></td><td>' +
                num(item.received) + '</td><td>' + num(item.ai_approved) +
                '</td><td>' + num(item.awaiting) + '</td><td>' +
                num(item.needs_review) + '</td></tr>'
              )));
        }
        if (incoming && d.submissions?.length) {
          html += panel(
            "Recent submissions",
            table(
              ["Vote", "Source", "Processing", "Result"],
              d.submissions.map((submission) =>
                '<tr><td>' + esc(submission.text) + '</td><td>' +
                esc(submission.source_label || submission.provider) +
                '</td><td class="submission-state">' + esc(submission.state) +
                '</td><td class="submission-result">' +
                esc(submission.reply || "Waiting for the voting worker") + '</td></tr>'
              ),
              true,
            ),
          );
        }
      } else if (page === "eligibility") {
        const show = showsCache.find((item) => item.id === selectedShowId);
        if (show?.kind === "legacy")
          throw new Error("Choose a chart show instead of the historical chart.");
        if (window.eligibilityLastShowId !== selectedShowId) {
          window.eligibilityLastShowId = selectedShowId;
          selectedEditionId = editor?.dataset.edition ? Number(editor.dataset.edition) : null;
          eligibilityResults = [];
          eligibilityQuery = "";
          eligibilitySearched = false;
        }
        const url = "workspace/eligibility?show_id=" + selectedShowId +
          (selectedEditionId ? "&edition_id=" + selectedEditionId : "");
        const d = await read(url);
        if (current !== generation) return;
        const selected = d.selected;
        selectedEditionId = selected?.id || null;
        eligibilityCreateDate = d.suggested_chart_date;
        eligibilityBroadcastDay = d.broadcast_weekday;
        eligibilityShowName = d.chart_show;
        const canEdit = d.can_prepare && selected && ["draft", "returned", "submitted"].includes(selected.status);
        const weekday = days[d.broadcast_weekday] || "Broadcast day";
        const count = selected?.candidates?.length || 0;
        const currentIds = new Set(selected?.candidates?.map((item) => item.id) || []);
        const editionLabel = (item) => item.status === "locked"
          ? (item.voting_open ? "Voting Open" : "Published") : "Draft · in progress";
        const statusClass = selected?.status === "locked" ? "approved"
          : selected?.status === "submitted" ? "submitted"
          : selected?.status === "returned" ? "returned" : "draft";
        const createButton = d.can_create
          ? '<button class="button primary" data-action="eligible-new">+ Create edition</button>'
          : "";
        const programmeSelect = (d.is_admin || stationAdmin)
          ? '<label class="eligible-programme-field">Chart programme' +
            '<select id="eligibility-show-select" aria-label="Select chart programme">' +
            showsCache.filter((item) => item.kind !== "legacy" && !item.is_archived).map((item) =>
              '<option value="' + item.id + '"' +
              (item.id === selectedShowId ? " selected" : "") + '>' +
              esc(item.name) + '</option>'
            ).join("") + '</select></label>'
          : '<div class="eligible-assigned"><span>CHART PROGRAMME</span>' +
            '<strong>' + esc(d.chart_show) + '</strong></div>';
        const editionItems = d.editions.length
          ? d.editions.map((item) =>
            '<button class="eligible-edition-option' +
            (selectedEditionId === item.id ? " is-selected" : "") +
            '" data-action="eligible-select" data-id="' + item.id + '"' +
            ' aria-pressed="' + String(selectedEditionId === item.id) + '">' +
            '<span>' + esc(item.chart_date) + '</span>' +
            '<small>' + esc(editionLabel(item)) +
            ' · ' + num(item.candidate_count) + ' songs</small></button>'
          ).join("")
          : '<p class="eligible-none">No chart editions yet.</p>';
        const intro = '<section class="eligible-intro" aria-label="Eligible songs workflow">' +
          '<div class="eligible-intro-heading"><span>CHART SHOW PREPARATION</span>' +
          '<h2>Choose the songs that can compete</h2>' +
          '<p>Select verified songs for an upcoming edition. You can include more candidates than ' +
          'the Top ' + num(d.chart_size) + ' chart positions. Listener votes determine the final rankings.</p></div>' +
          '<div class="eligible-steps" aria-label="Three-step publishing process">' +
          '<span><b>1</b> Create edition</span><span><b>2</b> Choose songs</span>' +
          '<span><b>3</b> Publish list</span></div></section>';
        const selectorPanel = panel("Programme and editions",
          '<div class="eligible-selector-body">' +
          '<div class="eligible-selector-top">' + programmeSelect +
          '<div class="eligible-overview">' +
          '<span>CHART SIZE<strong>Top ' + num(d.chart_size) + '</strong></span>' +
          '<span>BROADCAST<strong>' +
          esc(d.kind === "year_end" ? "Annual countdown" : weekday) + '</strong></span>' +
          '<span>ELIGIBILITY<strong class="' +
          (d.eligibility_enforced ? "eligible-enabled" : "eligible-inactive") + '">' +
          (d.eligibility_enforced ? "Enabled" : "Not yet published") +
          '</strong></span></div></div>' +
          '<div class="eligible-editions-title"><strong>Chart editions</strong>' +
          '<span>Select an edition to prepare or view its eligible songs</span></div>' +
          '<div class="eligible-edition-list">' + editionItems + '</div>' +
          (d.can_prepare && !d.can_create && d.kind === "year_end"
            ? '<p class="eligible-setup-notice">This annual programme needs a future voting campaign configured by the administrator before a new edition can be created.</p>'
            : "") +
          '</div>', createButton);
        const startPanel = '<section class="eligible-start">' +
          '<div class="eligible-start-symbol" aria-hidden="true">♪</div>' +
          '<div><h3>No shortlist prepared yet</h3>' +
          '<p>Start with a chart edition dated for the next ' +
          esc(d.kind === "year_end" ? "annual broadcast" : weekday + " broadcast") +
          '. Then search the verified music catalogue and choose competing songs.</p>' +
          (d.can_create
            ? '<p class="eligible-date-preview">Suggested chart date: <strong>' +
              esc(d.suggested_chart_date) + '</strong></p>' +
              '<button class="button primary" data-action="eligible-new">Create first edition</button>'
            : d.can_prepare ? '<p class="eligible-date-preview">Ask the administrator to configure the programme schedule before preparing an edition.</p>' : "") +
          '</div></section>';
        let candidatePanel = "";
        if (selected) {
          const details = '<div class="eligible-details">' +
            '<div class="eligible-statusline"><span class="eligible-status eligible-status--' +
            statusClass + '">' + esc(editionLabel(selected)) +
            '</span><span>Voting dates: <strong>' + esc(selected.voting_start) +
            '</strong> to <strong>' + esc(selected.voting_end) + '</strong></span></div>' +
            (selected.note ? '<p class="eligible-review-note"><strong>Review note:</strong> ' +
              esc(selected.note) + '</p>' : "") +
            (selected.status === "locked"
              ? '<p class="eligible-locked">Published by ' +
                esc(selected.published_by || selected.prepared_by) +
                '. This list is protected once published.</p>'
              : '') + '</div>';
          const previousNote = '<p class="eligible-previous-note">' +
            (selected.previous_chart?.available
              ? 'Last official edition: <strong>' + esc(selected.previous_chart.chart_date) +
                '</strong>. Previous positions are for reference only.'
              : 'No immediately preceding published chart is available for comparison.') +
            '</p>';
          const candidateContent = selected.candidates.length
            ? table(["Artist", "Song", "Previous position", "Prior votes", "Action"],
                selected.candidates.map((item) =>
                  '<tr><td>' + esc(item.artist) + '</td><td><strong>' +
                  esc(item.title) + '</strong></td><td class="chart-previous-rank">' +
                  (item.previous_rank == null ? '—' : '#' + num(item.previous_rank)) +
                  '</td><td>' + (item.previous_votes == null ? '—' : num(item.previous_votes)) +
                  '</td><td>' + (canEdit
                    ? btn("Remove", "eligible-remove", item.id)
                    : '<span class="eligible-row-state">Eligible song</span>') +
                  '</td></tr>'))
            : '<div class="eligible-candidate-empty">Your shortlist is empty. ' +
              'Search verified songs below and click <strong>Add to shortlist</strong>.</div>';
          const stats = '<div class="eligible-list-stats">' +
            '<div><strong>' + num(count) + '</strong><span>selected candidates</span></div>' +
            '<div><strong>Top ' + num(d.chart_size) + '</strong><span>published chart</span></div>' +
            '<p>The shortlist may contain more than ' + num(d.chart_size) +
            ' songs. Only the highest-ranked ' + num(d.chart_size) +
            ' appear in the official countdown.</p></div>';
          const searchPanel = canEdit
            ? '<div class="eligible-search">' +
              '<div class="eligible-search-heading"><h3>Add verified songs</h3>' +
              '<p>Search by artist or song title in the shared verified catalogue.</p></div>' +
              btn("Add eligible songs from Excel", "eligible-import") +
              '<form id="eligible-search-form" class="eligible-search-controls">' +
              '<label for="eligible-search-input" class="sr-only">Search verified songs</label>' +
              '<input id="eligible-search-input" name="q" type="search" maxlength="100" required' +
              ' placeholder="Enter an artist or song title" value="' + esc(eligibilityQuery) + '">' +
              '<button class="button primary" type="submit">Search catalogue</button></form>' +
              (eligibilitySearched
                ? '<div class="eligible-results-head"><strong>' +
                  (eligibilityResults.length
                    ? num(eligibilityResults.length) + ' verified songs found'
                    : 'No matching verified songs') + '</strong><span>' +
                  (eligibilityResults.length
                    ? 'Showing up to 30 results. Refine your search to find more.'
                    : 'Check the spelling or propose a new song below.') +
                  '</span></div>' +
                  (eligibilityResults.length
                    ? table(["Artist", "Song", "Select"],
                        eligibilityResults.map((item) =>
                          '<tr><td>' + esc(item.artist) + '</td><td>' +
                          '<strong>' + esc(item.title) + '</strong></td><td>' +
                          (currentIds.has(item.id)
                            ? '<span class="eligible-added">✓ Added</span>'
                            : btn("Add to shortlist", "eligible-add", item.id)) +
                          '</td></tr>'))
                    : '<p class="eligible-no-results">No matching verified songs in the shared catalogue.</p>')
                : '<p class="eligible-search-tip">Start by searching for an artist or song. ' +
                  'Only verified songs can be added directly.</p>') +
              '<div class="eligible-search-footer">' +
              '<span>Song not listed or not verified yet?</span>' +
              btn("Propose a new song", "eligible-suggest") + '</div></div>'
            : "";
          const submitBar = d.can_publish && ["draft", "returned", "submitted"].includes(selected.status)
            ? '<div class="eligible-submit-bar"><div><strong>Ready to publish?</strong>' +
              '<span>Check your verified songs, then publish directly. No administrator approval is needed.</span></div>' +
              '<button class="button primary" data-action="eligible-submit"' +
              (count === 0 ? ' disabled title="Add at least one verified song first"' : "") +
              '>Publish eligible list</button></div>'
            : "";
          const suggestions = selected.suggestions.length
            ? '<div class="eligible-suggestions"><h3>Proposed songs awaiting verification</h3>' +
              table(["Artist", "Song", "Review status", "Action"],
                selected.suggestions.map((item) =>
                  '<tr><td>' + esc(item.primary_artist || item.artist) +
                  (item.featured_artists ? '<br><small>feat. ' +
                    esc(item.featured_artists) + '</small>' : '') + '</td><td>' +
                  esc(item.title) + '</td><td>' + esc(item.status) +
                  '</td><td>' +
                  (d.is_admin && item.status === "pending"
                    ? btn("Link verified song", "eligible-proposal-accept", item.id) +
                      btn("Reject", "eligible-proposal-reject", item.id)
                    : '<span class="eligible-row-state">—</span>') +
                  '</td></tr>')) + '</div>' : "";
          candidatePanel = panel("Shortlist · " + selected.chart_date,
            details + stats + previousNote + candidateContent +
            searchPanel + suggestions + submitBar);
        }
        const nominations = d.nomination_interest?.length
          ? panel("Unlisted song nominations",
            '<p class="eligible-note-inset">These requests are recorded as nomination interest, not as official chart votes.</p>' +
            table(["Song requested", "Submissions"], d.nomination_interest.map((item) =>
              '<tr><td>' + esc(item.display_name) + '</td><td>' + num(item.n) + '</td></tr>')))
          : "";
        html = '<div class="eligible-page">' + intro + selectorPanel +
          (selected ? candidatePanel + nominations : startPanel) + '</div>';
      } else if (page === "stations") {
        const d = await read("workspace/stations");
        if (current !== generation) return;
        window.airvoteNetworkStations = d.stations;
        window.airvoteNetworkCompanies = d.companies || [];
        const active = d.stations.filter((station) => station.is_active).length;
        const stationCards = d.stations.map((station) => {
          const selected = station.slug === overview.station;
          const number = station.effective_bird_number
            ? "+" + station.effective_bird_number
            : "Not connected";
          const connection = station.number_source === "database"
            ? "Managed in AirVote"
            : station.number_source === "environment"
              ? "Existing Railway connection"
              : "Needs Bird number";
          return '<article class="network-station-card">' +
            '<div class="network-station-header"><div><strong>' +
              esc(station.name) + '</strong><small>' + esc(station.slug) +
              '</small></div><span class="show-status ' +
              (station.is_active ? "show-status--live" : "show-status--disabled") + '">' +
              (station.is_active ? "Active" : "Setup required") +
              '</span></div>' +
            '<div class="network-station-details">' +
              '<p><span>WhatsApp</span><strong>' + esc(number) +
              '</strong><small>' + esc(connection) + '</small></p>' +
              '<p><span>Chart shows</span><strong>' + num(station.chart_shows) +
              '</strong></p>' +
              '<p><span>Licensed company</span><strong>' +
              esc(station.company_name || "Unassigned") + '</strong></p>' +
              '</div>' +
            '<div class="network-station-actions">' +
              (selected ? '<span class="network-selected">Current workspace</span>' :
                btn("Open workspace", "admin-station", station.slug)) +
              btn("Configure station", "network-station-edit", station.slug) +
            '</div></article>';
        }).join("");
        html = '<div class="network-page">' +
          '<div class="network-intro"><div><h2>Station management</h2>' +
          '<p>One company-wide AirVote licence covers all stations belonging to that broadcaster. ' +
          'Stations retain independent votes, programme codes and presenter permissions.</p>' +
          '</div><div class="network-station-actions">' +
          btn("+ Add company", "network-company-new") +
          btn("+ Add station", "network-station-new") + '</div></div>' +
          '<div class="network-metrics">' +
          '<div><span>Registered stations</span><strong>' + num(d.stations.length) + '</strong></div>' +
          '<div><span>Active stations</span><strong>' + num(active) + '</strong></div>' +
          '<div><span>Awaiting setup</span><strong>' + num(d.stations.length - active) + '</strong></div>' +
          '</div><div class="network-grid">' + stationCards + '</div>' +
          '<section class="panel network-guidance"><h2>Set up a new station</h2>' +
          '<div class="network-steps">' +
          '<p><b>1.</b> Create a station. AirVote generates its permanent ID automatically.</p>' +
          '<p><b>2.</b> Open the station workspace and create its chart shows. Give each show a distinct voting code, voting schedule and presenter.</p>' +
          '<p><b>3.</b> Assign presenter accounts so presenters can select and publish eligible songs before voting opens.</p>' +
          '<p><b>4.</b> Connect the Bird receiving number, then activate the station and enable its shows.</p>' +
          '</div><p class="hint">A phone number must already be connected to Bird and its signed webhook configured. Adding a number here only routes incoming messages; it does not purchase or connect a WhatsApp number.</p></section>' +
          '</div>';
      } else if (page === "presenters") {
        const d = await read("workspace/presenters");
        if (current !== generation) return;
        window.presenterAccounts = d;
        const choices = showsCache.filter((item) =>
          item.kind !== "legacy" && !item.is_archived
        );
        html = '<div class="presenter-page">' +
          panel("Presenter accounts · " + esc(overview.station),
            '<p class="hint">Assign each presenter to one chart show in the selected station. They sign in with their own username and password; only the central administrator can change assignments.</p>' +
            (d.presenters.length ? table(
              ["Username", "Assigned chart show", "Login", "Action"],
              d.presenters.map((item) =>
                '<tr><td><strong>' + esc(item.username) + '</strong></td><td>' +
                esc(item.chart_show) + '</td><td>' +
                (item.active ? "Active" : "Inactive") + '</td><td>' +
                btn("Change assignment", "presenter-reassign", item.user_id) +
                '</td></tr>'
              )
            ) : '<p class="show-queue-empty">No presenters assigned to this station yet.</p>'),
            '<a class="button secondary" href="/accounts/staff/accounts/?role=presenter">Create account</a>') +
          panel("Existing station accounts",
            '<p class="hint">Existing station accounts continue to work. The administrator can assign an account to a specific programme without changing its password.</p>' +
            (d.unassigned_accounts.length ? table(
              ["Username", "Status", "Action"],
              d.unassigned_accounts.map((item) =>
                '<tr><td>' + esc(item.username) + '</td><td>' +
                (item.active ? "Active" : "Inactive") + '</td><td>' +
                (choices.length ? btn("Assign chart show", "presenter-assign", item.user_id) : "") +
                '</td></tr>'
              )
            ) : '<p class="show-queue-empty">All current station accounts have assignments.</p>')) +
          '</div>';
      } else if (page === "shows") {
        window.studioShows = showsCache;
        const programmeShows = showsCache.filter((show) => show.kind !== "legacy");
        const liveCount = programmeShows.filter((show) => show.accepting).length;
        const cardMarkup = showsCache.filter((show) => !show.is_archived).map((show) => {
          const historical = show.kind === "legacy";
          const archived = show.is_archived;
          const status = show.accepting ? "Accepting votes"
            : archived ? "Archived"
            : historical ? "Historical"
            : show.early_closed ? "Closed early"
            : show.campaign_ended || (show.is_enabled && show.schedule_mode === "manual" && !show.manual_open) ? "Voting closed"
            : show.is_enabled ? "Outside voting hours" : "Disabled";
          const statusStyle = show.accepting ? "live"
            : historical ? "historical" : archived ? "archived"
            : show.is_enabled ? "scheduled" : "disabled";
          const typeLabel = show.video_line ? "VIDEO COUNTDOWN" : historical ? "STATION ARCHIVE"
            : show.kind === "year_end" ? "ANNUAL COUNTDOWN" : "WEEKLY PROGRAMME";
          const code = show.video_line ? "0719122204" : historical ? '<span class="show-code legacy-code">Historical records only</span>'
            : '<span class="show-code">' + esc(show.code) + '</span>';
          const detail = historical ? "Existing station-wide votes and saved charts"
            : show.kind === "year_end" ? "Separate Top 50 campaign"
            : "Top " + show.chart_size + " · " + esc(days[show.broadcast_weekday] || "Saturday") + " broadcast";
          const broadcastTime = show.broadcast_start
            ? show.broadcast_start + (show.broadcast_end ? "–" + show.broadcast_end : " · end time to confirm")
            : "To be confirmed";
          const broadcast = historical ? "" :
            '<p class="show-broadcast"><strong>On air:</strong> ' +
            (show.kind === "year_end" ? "Date to be confirmed" : esc(days[show.broadcast_weekday])) +
            ' · ' + esc(broadcastTime) + '</p>' +
            '<p class="show-presenter"><strong>Presenter:</strong> ' +
            esc(show.presenter_name || "To be assigned") + '</p>';
          return '<article class="show-card' + (archived ? " is-archived" : "") + '">' +
            '<div class="show-card-top">' +
              '<span class="show-type">' + typeLabel + '</span>' +
              '<span class="show-status show-status--' + statusStyle + '">' + status + '</span>' +
            '</div>' +
            '<h3 class="show-card-title">' + esc(show.name) + '</h3>' +
            '<p class="show-card-description">' + detail + '</p>' +
            broadcast +
            (show.early_closed ? '<p class="show-presenter">Voting will reopen at the next scheduled weekly window.</p>' : "") +
            '<div class="show-code-block"><span class="show-code-label">' + (show.video_line ? "WHATSAPP NUMBER" : "VOTING CODE") + '</span>' +
              code + '</div>' +
            (historical ? "" : '<p class="show-vote-example">Send: <strong>' +
              (show.video_line ? 'Artist - Song Title' : esc(show.code) + ' Artist - Song') + '</strong></p>') +
            '<div class="show-card-actions">' +
              btn("View results", "show-select", show.id) +
              (showsData.can_close_voting && show.accepting && !historical && !archived
                ? btn("Close voting now", "show-close", show.id) : "") +
              ((showsData.is_admin || stationAdmin || managerStudio) && !historical && !archived
                ? btn("Edit settings", "show-edit", show.id) +
                  (show.video_line ? btn("Add video nominee", "video-nominee", show.id) + '<a class="button secondary" href="/video-top-50/">Public shortlist</a>' : btn("Duplicate", "show-duplicate", show.id)) +
                  (managerStudio || show.video_line ? "" : btn("Archive", "show-archive", show.id))
                : "") +
            '</div>' +
          '</article>';
        }).join("");
        html = '<div class="show-page">' +
          '<div class="show-summary" aria-label="Programme overview">' +
            '<div class="show-summary-item"><span>Chart shows</span><strong>' +
              num(programmeShows.length) + '</strong></div>' +
            '<div class="show-summary-item"><span>Accepting votes now</span><strong>' +
              num(liveCount) + '</strong></div>' +
            '<div class="show-summary-item"><span>Voting codes</span><strong>' +
              (programmeShows.some(s => s.video_line) ? "No code needed" : showsData.require_codes ? "Required" : "Optional") + '</strong></div>' +
          '</div>' +
          (!liveCount
            ? '<section class="review-callout" role="status"><h3>No chart shows are accepting votes</h3>' +
              '<p>All programme voting windows at this station are currently closed. ' +
              'Messages containing programme codes are safely held rather than counted. ' +
              (showsData.is_admin
                ? 'Use Edit settings below to enable a programme and configure its voting window.'
                : 'Please contact the administrator to open the programme.') +
              '</p></section>'
            : '') +
          (showsData.unassigned_pending
            ? '<section class="review-callout" role="status"><h3>' +
              num(showsData.unassigned_pending) + ' votes need routing review</h3>' +
              '<p>These messages were not counted. The Unassigned votes list below shows the reason.</p></section>'
            : '') +
          '<section class="panel show-directory" aria-labelledby="show-directory-title">' +
            '<div class="show-directory-head">' +
              '<div><h2 id="show-directory-title">Programmes for this station</h2>' +
                '<p>Manage each programme independently. Previous station votes remain preserved.</p></div>' +
              ((!programmeShows.some(s => s.video_line) && (showsData.is_admin || stationAdmin || managerStudio)) ? btn("+ Create chart show", "show-new") : "") +
            '</div>' +
            '<div class="show-grid">' + cardMarkup + '</div>' +
          '</section>';
        if (!programmeShows.some(s => s.video_line) && (showsData.is_admin || stationAdmin || managerStudio)) {
          const waiting = await read("workspace/unassigned?suggest=1&page=" + unassignedPage);
          if (current !== generation) return;
          unassignedPage = waiting.page;
          window.studioUnassigned = waiting.items;
          const flagged = await read("workspace/spam");
          if (current !== generation) return;
          window.studioSpam = flagged.items;
          html += '<div class="show-settings-grid">' +
            (showsData.is_admin ? '<section class="panel show-settings-panel" aria-labelledby="show-multiplier-title">' +
              '<div class="show-settings-head"><h2 id="show-multiplier-title">Station vote multiplier</h2>' +
                '<span class="show-multiplier-current">×' + activeVoteMultiplier + '</span></div>' +
              '<p>Applies to the selected station and all its chart shows. Listener votes remain unchanged; charts display weighted points separately. Published editions keep their saved multiplier.</p>' +
              btn("Change multiplier", "station-multiplier") +
            '</section>' : '') +
            '<section class="panel show-settings-panel" aria-labelledby="show-code-policy-title">' +
              '<div class="show-settings-head"><h2 id="show-code-policy-title">Voting code settings</h2>' +
                '<span class="show-status show-status--' + (showsData.require_codes ? "live" : "scheduled") + '">' +
                (showsData.require_codes ? "Codes required" : "Compatibility mode") +
                '</span></div>' +
              '<p>' + (showsData.codes_enforced_by_shows
                ? "Programme codes are enforced for this multi-chart station. Missing and unknown codes are held for review, not counted under historical charts."
                : showsData.require_codes
                ? "Listeners must include a programme code. Unknown codes are held for review."
                : "No coded programmes have been configured. Enable codes before opening voting.") +
              '</p>' +
              (showsData.codes_enforced_by_shows ? "" :
                btn(showsData.require_codes ? "Make codes optional" : "Require programme codes", "show-policy")) +
            '</section>' +
            '<section class="panel show-settings-panel unassigned-panel" aria-labelledby="show-unassigned-title">' +
              '<div class="show-settings-head"><h2 id="show-unassigned-title">Unassigned votes</h2>' +
                '<span class="show-queue-count">' + num(waiting.total) + ' awaiting review</span></div>' +
              '<p>Review the message and choose its chart show, or dismiss it.</p>' +
              (showsData.station === "power_fm" && showsData.is_admin ?
                btn("Process Power FM Top 40 backlog", "power40-recovery") +
                btn("Resolve all awaiting routing review", "power-reconcile") +
                '<p id="power40-status" role="status"></p>' : '') +
              (showsData.station === "radio_zimbabwe" && showsData.is_admin ?
                btn("Preview vote recovery", "recover-held") + btn("Review suggested matches", "recover-suggestions") + btn("Check counted recovery votes", "recovery-audit") + '<p id="recovery-status" role="status"></p>' : '') +
              (showsData.station === "national_fm" && showsData.is_admin ? (showsData.nfm_auto_recovery ? '<p role="status"><strong>Automatic Top 50 recovery</strong> · ' +
                num(showsData.nfm_auto_recovery.recovered_messages) + ' messages recovered · ' +
                num(showsData.nfm_auto_recovery.unmatched_messages) + ' archived without a clear match · ' +
                num(showsData.nfm_auto_recovery.excluded_messages) + ' excluded. Original receipts are retained.</p>' : '') +
                btn("Preview intelligent Top 50 recovery", "nfm50-preview") + '<label>Repeat a preview through receipt <input id="nfm50-cutoff" type="number" min="1" step="1"></label>' + btn("Preview through receipt", "nfm50-cutoff-preview") + '<p id="nfm50-recovery-status" role="status"></p>' : '') +
              (waiting.items.length
                ? '<div class="show-queue-table">' + table(
                    ["Vote text", "Received (CAT)", "Intended chart", "Reason", "Actions"],
                    waiting.items.map((item) => {
                      const received = new Date(item.received_at);
                      return '<tr><td class="show-queue-text">' + esc(item.text) +
                        (item.suggestion ? '<small>Catalogue match: ' + esc(item.suggestion.vote_text) +
                          (item.suggestion.clear_route ? '' : ' · Confirm programme') + '</small>' : '') +
                        '</td><td><time datetime="' + esc(item.received_at) + '"><span>' +
                        esc(receiptDate.format(received)) + '</span><span>' + esc(receiptTime.format(received)) +
                        '</span></time></td><td>' + esc(item.intended_show || "Unspecified") +
                        (item.code ? " (" + esc(item.code) + ")" : "") +
                        '</td><td>' + esc(item.reason.replaceAll("_", " ")) +
                        '</td><td><div class="show-queue-actions">' +
                        (item.reason === "show_closed"
                          ? '<span class="show-queue-count">Voting closed</span>'
                          : btn("Assign", "show-assign", item.id)) +
                        btn("Dismiss", "show-dismiss", item.id) + senderButton(item, "unassigned") + '</div></td></tr>';
                    }), true
                  ) + '</div>' + (waiting.pages > 1 ? '<div class="table-footer"><span>Page ' +
                    num(waiting.page) + ' of ' + num(waiting.pages) + '</span><div class="pagination">' +
                    (waiting.page > 1 ? btn("Previous", "unassigned-page", waiting.page - 1) : "") +
                    (waiting.page < waiting.pages ? btn("Next", "unassigned-page", waiting.page + 1) : "") +
                    '</div></div>' : "")
                : '<p class="show-queue-empty">No unassigned votes at this station.</p>') +
            '</section>' +
            '<section class="panel show-settings-panel show-spam-panel" aria-labelledby="show-spam-title">' +
              '<div class="show-settings-head"><h2 id="show-spam-title">Suspected spam votes</h2>' +
                '<span class="show-queue-count show-spam-count">' +
                num(flagged.pending) + ' flagged for review</span></div>' +
              '<p>Repeated submissions or unusually rapid votes from the same sender are held before AI processing. They are not counted unless the administrator releases them. Popular songs voted for by different listeners are unaffected.</p>' +
              (flagged.items.length
                ? '<div class="show-queue-table">' + table(
                    ["Received", "Listener", "Chart show", "Vote", "Flag", "Review"],
                    flagged.items.map((item) =>
                      '<tr><td>' + esc(new Date(item.received_at).toLocaleString()) +
                      '</td><td>' + esc(item.listener) +
                      '</td><td>' + esc(item.show) +
                      '</td><td class="show-queue-text">' + esc(item.text) +
                      '</td><td>' + esc(item.reason.replaceAll("_", " ")) +
                      '</td><td><div class="show-queue-actions">' +
                      btn("Release", "spam-release", item.id) +
                      btn("Dismiss", "spam-dismiss", item.id) + senderButton(item, "spam") +
                      '</div></td></tr>'
                    )
                  ) + '</div>'
                : '<p class="show-queue-empty">No suspicious votes are currently awaiting review.</p>') +
            '</section>' +
          '</div>';
        }
        html += '</div>';
      } else if (page === "archives") {
        const d = await read(
          "chart/archives?" + (showsData.is_presenter ? "show_id=" + selectedShowId :
            archiveShowId ? "show_id=" + archiveShowId : "scope=station") +
            (query ? "&year=" + encodeURIComponent(query) : ""),
        );
        html = panel(
          "Chart archives",
          `<form id="search-form" class="toolbar" role="search"><label>Year <input id="archive-year-search" name="q" type="number" min="1900" max="9999" aria-label="Filter archive year" value="${esc(query || d.year)}"></label><button class="button secondary" type="submit">Load</button></form>` +
            (d.charts.length
              ? table(
                  ["Edition", "Voting period", "Votes", "Open"],
                  d.charts.map(
                    (c) =>
                      `<tr><td>${esc(c.chart_show)} · ${c.is_year_end ? "Year-end Top 50" : "Top " + c.chart_size + " · " + (c.chart_date || "Week " + c.week_number)}</td><td>${esc(c.week_start)} – ${esc(c.week_end)}</td><td>${num(c.chart_votes ?? c.total_score ?? c.total_votes)}</td><td>${btn("View chart", "archive", c.id)}</td></tr>`,
                  ),
                )
              : empty),
          permissions.can_publish && (showsData.is_presenter || archiveShowId === selectedShowId) && !selectedShow?.is_archived
            ? btn(selectedShow?.video_line ? "Publish Video Top 50" : selectedShow?.kind === "year_end" ? "Publish year-end Top 50" : selectedShow?.kind === "legacy" ? "Save Saturday chart" : "Publish this chart", "publish") + (selectedShow?.kind === "legacy" ? btn("Save December Top 50", "publish-year") : "")
            : "",
        );
      } else if (page === "administration") {
        const d = await read("workspace/administration");
        const selected = d.stations.find(s => s.id === overview.station);
        const controls = [
          ["stations", "Manage stations", "Station details, companies and WhatsApp routing"],
          ["multiplier", "Vote Multiplier", "Weighted scoring for this station"],
          ["intelligence", "AI matching intelligence", "Song matching and station voting rules"],
          ["connections", "Connections & queues", "Provider status and background jobs"],
          ["activity", "Activity history", "Recorded changes and publications"],
        ];
        html = `<nav class="admin-tools" aria-label="Administration tools">${controls.filter(([key]) => canOpenSection(key)).map(([key, label, description]) =>
          `<button type="button" data-page="${key}"><strong>${label}</strong><small>${description}</small><span aria-hidden="true">→</span></button>`
        ).join("")}</nav><div class="admin-metrics">${[
          ["Listener votes", num(d.summary.votes), stationAdmin ? "Selected station · all time" : "All stations · all time"],
          ["Awaiting review", num(d.summary.pending_songs), stationAdmin ? "Songs at this station" : "Songs across the network"],
          ["Access requests", num(d.summary.pending_accounts), "Accounts awaiting activation"],
          ["Active accounts", num(d.summary.active_accounts), "Approved station team members"],
        ].map(([label,value,note]) => `<div class="admin-metric"><span>${label}</span><strong>${value}</strong><small>${note}</small></div>`).join("")}</div>
        <div class="admin-grid"><div class="admin-main">
        ${panel("Station directory", `<div class="station-directory">${d.stations.map(station => `<article class="station-tile ${station.id === overview.station ? "selected" : ""}"><div class="station-tile-heading"><img class="station-art" src="${esc(station.logo)}" data-logo-fallback="${esc(station.logo_fallback)}" alt=""><div><h3>${esc(station.name)}</h3><small>${station.id === overview.station ? "Current workspace" : "Independent station workspace"}</small></div></div><div class="station-tile-stats"><span><strong>${num(station.votes)}</strong> received votes</span><span><strong>${num(station.pending)}</strong> to review</span><span><strong>${num(station.spam)}</strong> spam flags</span></div>${station.id === overview.station ? '<span class="access-badge">Selected</span>' : btn("Open station", "admin-station", station.id)}</article>`).join("")}</div>`)}
        ${panel("Accounts & access", `<div class="admin-section-intro"><p>Approve access for the station shown. Account management includes station assignments, password resets and deactivation.</p></div>` + table(["Team member", "Assigned station", "Access", "Action"], d.accounts.map(u => `<tr><td><strong>${esc(u.name || u.username)}</strong><br><small>@${esc(u.username)}</small></td><td>${esc(u.station)}</td><td><span class="access-badge ${u.active ? "" : "pending"}">${u.active ? "Active" : "Awaiting activation"}</span></td><td>${stationAdmin ? (u.managed_by_super_admin ? '🔒 Managed by Super Admin' : '<a class="account-link" href="/accounts/staff/accounts/?station=' + encodeURIComponent(stationId) + '&amp;edit=' + u.staff_id + '">Manage account →</a>') : u.active ? '<a class="account-link" href="/admin/auth/user/' + u.id + '/change/">Manage account →</a>' : btn("Approve access", "approve-account", u.id)}</td></tr>`)), stationAdmin ? '<a class="button secondary" href="/accounts/staff/accounts/">Manage accounts</a>' : '<a class="button secondary" href="/admin/auth/user/">Manage accounts</a>' )}
        </div><aside class="admin-aside">
        <section class="admin-station-focus"><span class="studio-kicker">CURRENT WORKSPACE</span><h2>${esc(selected?.name)}</h2><p>These controls apply to this station.</p></section>
        ${panel("Station controls", `<div class="admin-action-list"><button data-page="review"><strong>Review music <span>→</span></strong><small>Edit, verify, reject or merge songs.</small></button><button data-action="publish"><strong>Publish selected chart <span>→</span></strong><small>Save the final positions for the selected edition.</small></button><button data-page="shows"><strong>Manage chart shows <span>→</span></strong><small>Choose the year-end chart show before publishing.</small></button><button data-page="shows"><strong>Review suspected spam <span>→</span></strong><small>Flagged votes across the selected station: ${num(selected?.spam || 0)}.</small></button>${permissions.is_admin ? '<button data-action="station-multiplier"><strong>Station vote multiplier <span>→</span></strong><small>Configure weighted points for the selected station (×1–×10).</small></button>' : ''}<button data-page="archives"><strong>Chart archives <span>→</span></strong><small>Revisit and export saved editions.</small></button><button data-action="station-password"><strong>Station password <span>→</span></strong><small>Manage access when switching stations.</small></button></div>`)}

        </aside></div>`;
      } else if (page === "multiplier") {
        const data = await read("workspace/multiplier");
        html = panel("Vote Multiplier", "<p>Current multiplier ×" + num(data.vote_multiplier) + "</p>" +
          btn("Change multiplier", "station-multiplier"));
      } else if (page === "intelligence") {
        const d = await read("workspace/intelligence");
        const cfg = d.config;
        const metric = (key) => d.metrics[key] == null ? "—" : num(d.metrics[key]);
        const score = (value) => value == null ? "—" : (value * 100).toFixed(1) + "%";
        html =
          '<div class="intelligence-page"><div class="intelligence-settings">' +
          panel("Song matching",
            '<div id="intelligence-form" class="intelligence-form">' +
            showSelectField("OpenAI model", "model_override",
              d.model_options.map(option => [option.value, option.label]), cfg.model_override) +
            '<p class="hint">Model availability and cost depend on your OpenAI account. Failed calls are queued for retry.</p>' +
            showSelectField("Reuse verified phrases", "cache_mode",
              [["inherit", "Use Railway default"], ["on", "Enabled"], ["off", "Disabled"]], cfg.cache_mode) +
            '<fieldset class="candidate-settings"><legend>Candidate selection</legend>' +
            '<p class="hint">These thresholds determine which songs reach verification.</p>' +
            '<label class="field">Shortlist size (5–24)<input type="number" name="shortlist_limit" min="5" max="24" required value="' +
            esc(cfg.shortlist_limit) + '"></label>' +
            '<div class="threshold-pair">' +
            [["Artist", "retrieval_min_artist"], ["Song title", "retrieval_min_title"]].map(([label, key]) =>
              '<label class="field">' + label + ' (0.55–0.80)<input type="number" name="' + key +
              '" min="0.55" max="0.80" step="0.01" required value="' + esc(cfg[key]) + '"></label>').join("") +
            '</div></fieldset><div class="intelligence-actions"><button type="button" class="button primary" data-action="save-intelligence">Save matching settings</button></div></div>') +
          panel("Station voting rules",
            '<div id="station-voting-form" class="intelligence-form">' +
            '<label class="field">Daily votes per listener<input type="number" name="station_daily_limit" min="1" max="100" step="1" inputmode="numeric" placeholder="No station-wide cap" value="' +
            esc(d.vote_policy.station_daily_limit ?? "") + '"></label>' +
            '<p class="hint">Applies across this station’s chart shows and channels. Leave blank to use each show’s own limit.</p>' +
            showSelectField("Same song, same day", "repeat_song_policy",
              [["inherit", "Use existing system rules"], ["block", "Block repeat votes"], ["allow", "Allow repeats within daily limits"]],
              d.vote_policy.repeat_song_policy) +
            '<p class="hint">Repeat checks include confirmed aliases and votes awaiting verification.</p>' +
            '<div class="intelligence-actions"><button type="button" class="button primary" data-action="save-station-voting">Save station voting rules</button></div></div>') +
          '</div>' +
          panel("Last seven days",
            '<p class="hint intelligence-intro">These figures cover verification activity recorded since the diagnostics upgrade. Earlier votes are not backfilled.</p>' +
            '<div class="intelligence-stats" role="list">' +
              [["Processed", "total"], ["Approved", "approved"], ["Human review", "review"],
               ["Awaiting retry", "retry"], ["Successful AI calls", "api_success"], ["AI call errors", "api_error"]]
                 .map(([label, key]) =>
                   '<div class="intelligence-stat" role="listitem"><span class="intelligence-stat-label">' +
                   esc(label) + '</span><strong class="intelligence-stat-value">' + metric(key) +
                   '</strong></div>').join("") +
            '</div><p class="hint intelligence-timings">Average OpenAI time: ' +
              (d.metrics.avg_api_ms == null ? "—" : num(d.metrics.avg_api_ms) + " ms") +
              ' · Average matching queue wait: ' +
              (d.metrics.avg_queue_ms == null ? "—" : num(d.metrics.avg_queue_ms) + " ms") + '</p>') +
          panel("Recent verification decisions",
            '<p class="hint">' + esc(d.note) + '</p>' +
            (d.items.length ? table(
              ["When", "Trace / vote", "Method", "Candidates", "Fuzzy / artist / title", "API", "Decision"],
              d.items.map((item) => '<tr><td>' + esc(new Date(item.at).toLocaleString()) +
                '</td><td title="' + esc(item.trace_id) + '">' + esc(item.trace_id.slice(0, 8)) +
                ' · #' + esc(item.vote_id) + '</td><td>' + esc(item.method) +
                (item.model ? '<small> · ' + esc(item.model) + '</small>' : '') +
                '</td><td>' + num(item.candidate_count) +
                '</td><td>' + score(item.fuzzy) + ' / ' + score(item.artist) + ' / ' + score(item.title) +
                '</td><td>' + esc(item.api_status) +
                (item.api_ms == null ? '' : ' · ' + num(item.api_ms) + 'ms') +
                '</td><td>' + esc(item.decision + " (" + item.reason + ")") + '</td></tr>'),
              true) : '<p class="hint">Verification decisions will appear here as this station processes votes.</p>')) + '</div>';
      } else if (page === "activity") {
        const d = await read("workspace/audit?page=" + pagination);
        html = panel(
          "Activity log",
          (d.items.length
            ? d.items
                .map(
                  (a) =>
                    `<div class="audit-item"><div><strong>${esc(a.action)}</strong><p>${esc(a.actor)}</p><p>${esc(a.details.after?.name || a.details.before?.name || (a.details.week_start ? "Week beginning " + a.details.week_start : a.details.count !== undefined ? a.details.count + " jobs" : "Station record updated"))}</p></div><time>${esc(new Date(a.created_at).toLocaleString())}</time></div>`,
                )
                .join("")
            : empty) + pager(d),
        );
      } else {
        const d = await read("workspace/health");
        html = panel(
          "Connections",
          `<div class="settings-section"><p>${esc(d.note)}</p><div class="settings-row"><strong>Background worker</strong><span>${d.worker_online ? "Online" : "No recent heartbeat"}</span></div>${d.providers.map((p) => `<div class="settings-row"><strong>${esc(p.name)}</strong><span>${p.configured ? "Configured" : "Not configured"}</span></div>`).join("")}<p>Daily limit: ${num(d.daily_limit)} · AI matching: ${d.ai_enabled ? "enabled" : "disabled"}</p></div><div class="settings-section"><h2>Processing queues</h2>${Object.entries(
            d.queues,
          )
            .map(
              ([name, counts]) =>
                `<p><strong>${esc(name)}</strong>: ${esc(
                  Object.entries(counts)
                    .map(([s, n]) => s + ": " + n)
                    .join(", ") || "Empty",
                )}</p>`,
            )
            .join(
              "",
            )}${d.can_retry ? '<a class="button secondary" href="/admin/auth/user/">Manage staff</a>' + btn("Set station password", "station-password") + btn("Retry failed jobs", "retry") : ""}</div>`,
        );
      }
      if (current !== generation) return;
      if ((permissions.is_admin || stationAdmin) && adminSections.includes(page)) {
        html = '<div class="workspace-tools"><button class="button secondary" data-page="administration">← Admin control</button></div>' + html;
      }
      if (["overview", "incoming", "archives"].includes(page) && !showsData.is_presenter) {
        const selection = page === "archives" ? archiveShowId : selectedShowId;
        html = '<div class="workspace-tools"><label>Chart show <select id="chart-show-select">' +
          (page === "archives" ? '<option value="">All chart shows</option>' : '') +
          showsCache.filter((show) => page === "archives" || !show.is_archived || show.id === selection)
            .map((show) => '<option value="' + show.id + '"' + (show.id === selection ? ' selected' : '') + '>' + esc(show.name) + (show.is_archived ? " (archived)" : "") + '</option>').join("") +
          '</select></label></div>' + html;
      }
      if (background === true && ($("modal").open || document.activeElement?.matches("input, select, textarea") ||
          document.querySelector("#chart-options[data-editing]"))) return;
      $("page-content").innerHTML = html;
      enhanceTables();
      if (focusState) {
        const nextField = document.getElementById(focusState.id);
        if (nextField) {
          nextField.focus({ preventScroll: true });
          if (focusState.start !== null) {
            try { nextField.setSelectionRange(focusState.start, focusState.end); }
            catch { /* Only text inputs expose selection. */ }
          }
        }
      }
      status(true);
      if (page === "overview") drawTimeline(overview.timeline);
      $("last-updated").textContent =
        "Updated " + new Date().toLocaleTimeString();
      if (overview.today) $("today-label").textContent = overview.today;
    } catch (error) {
      if (current !== generation) return;
      if (error.name === "AbortError") return;
      if (error.status === 403) {
        status(true);
        const back = adminSections.includes(page)
          ? '<div class="workspace-tools"><button class="button secondary" data-page="administration">← Admin control</button></div>'
          : "";
        $("page-content").innerHTML = back + panel("Permission Denied",
          '<p role="alert">Your account cannot access this content for the selected station.</p>');
        return;
      }
      status(false);
      $("offline-banner").textContent =
        error.message + " Previous results, if shown, have not been updated.";
      if ($("page-content").querySelector(".loading"))
        $("page-content").innerHTML =
          `<div class="empty">${esc(error.message)}<p>Reconnecting automatically…</p></div>`;
    } finally {
      if (current === generation) {
        $("page-content").setAttribute("aria-busy", "false");
        schedule();
      }
    }
  }
  function schedule() {
    clearTimeout(timer);
    timer = setTimeout(() => {
      const editing =
        document.activeElement?.matches("input, select, textarea") ||
        $("modal").open;
      if (
        !document.hidden &&
        !editing && !(page === "catalogue" && catalogueCollection === "videos") &&
        !document.querySelector("#chart-options[data-editing]") &&
        !$("station-dialog").open
      )
        render(true);
      else schedule();
    }, 15000);
  }
  function drawTimeline(days) {
    const canvas = $("timeline");
    if (!canvas) return;
    const ctx = canvas.getContext("2d"),
      max = Math.max(1, ...days.map((d) => d.count));
    days.forEach((d, i) => {
      const x = i * 72 + 16,
        h = (d.count / max) * 160;
      ctx.fillStyle = "#28634b";
      ctx.fillRect(x, 184 - h, 38, Math.max(2, h));
      ctx.fillStyle = "#52665a";
      ctx.font = "18px Segoe UI";
      ctx.fillText(
        new Date(d.date + "T12:00:00").toLocaleDateString("en", {
          weekday: "short",
        }),
        x,
        215,
      );
      ctx.fillText(String(d.count), x, 170 - h);
    });
    $("timeline-summary").textContent = days
      .map((d) => d.date + ": " + num(d.count))
      .join(" · ");
  }
  function toast(message) {
    clearTimeout(toastTimer);
    $("toast").textContent = message;
    $("toast").classList.remove("hidden");
    toastTimer = setTimeout(() => $("toast").classList.add("hidden"), 5000);
  }

  function setMobileNavigation(open, restoreFocus = false) {
    const toggle = $("menu-toggle");
    const sidebar = $("sidebar");
    const backdrop = $("sidebar-backdrop");
    const shouldOpen = open && window.matchMedia("(max-width: 700px)").matches;
    const wasOpen = sidebar.classList.contains("open");
    sidebar.classList.toggle("open", shouldOpen);
    backdrop.hidden = !shouldOpen;
    toggle.setAttribute("aria-expanded", String(shouldOpen));
    document.body.classList.toggle("nav-open", shouldOpen);
    document.documentElement.classList.toggle("nav-open", shouldOpen);
    if (!shouldOpen && wasOpen && restoreFocus && window.matchMedia("(max-width: 700px)").matches) {
      toggle.focus({ preventScroll: true });
    }
  }
  function navigate(next) {
    if (managerStudio && !["shows", "incoming"].includes(next)) {
      const params = new URLSearchParams({tab: next});
      if (next === "overview" && selectedShowId && showsCache.some(show => show.id === selectedShowId && show.kind !== "legacy")) {
        params.set("show", selectedShowId);
      }
      location.assign("/accounts/staff/?" + params);
      return;
    }
    if (!canOpenSection(next)) next = "overview";
    if (document.body.hasAttribute("data-server-workspace")) {
      location.assign("/?section=" + encodeURIComponent(next));
      return;
    }
    clearTimeout(liveSearchTimer);
    clearTimeout(eligibleSearchTimer);
    clearTimeout(proposalSearchTimer);
    eligibleSearchSequence++;
    proposalSearchSequence++;
    page = next;
    pagination = 1;
    query = "";
    generation++;
    $("page-eyebrow").hidden = page !== "overview";
    $("page-title").textContent = titles[page];
    $("page-description").textContent = {
      overview:
        "Received votes, verified results and songs waiting for review.",
      incoming: "Listener submissions in the order they reached your station.",
      review: "Check artist names and titles before approving chart entries.",
      catalogue: "Browse music and ZBC Top 50 videos.",
      archives: "Editions are saved automatically when voting closes and outstanding vote checks are complete.",
      shows: "Programmes, voting codes, schedules and per-show settings.",
      stations: "Create stations, connect WhatsApp numbers and manage station settings.",
      eligibility: "Choose verified songs for each chart edition and publish eligible lists directly.",
      presenters: "Assign each presenter to exactly one station and chart show.",
      administration: "Manage accounts and oversee voting across every station.",
      activity: "A record of catalogue changes and chart publications.",
      intelligence: "Manage song matching and voting rules for the selected station.",
      connections: "Provider setup, background workers and processing queues.",
      multiplier: "Weighted scoring for the selected station.",
    }[page];
    if (stationAdmin && page === "catalogue") $("page-description").textContent = "Add songs, import Excel workbooks and review songs for the selected station.";
    if (stationAdmin && page === "administration") $("page-description").textContent = "Manage accounts and oversee voting at this station.";
    document
      .querySelectorAll("[data-page]")
      .forEach((b) => {
        const active = b.dataset.page === page || (b.classList.contains("nav-item") && b.dataset.page === "administration" && adminSections.includes(page));
        b.classList.toggle("active", active);
        if (b.classList.contains("nav-item")) {
          if (active) b.setAttribute("aria-current", "page");
          else b.removeAttribute("aria-current");
        }
      });
    setMobileNavigation(false);
    $("page-content").innerHTML = '<div class="loading">Loading…</div>';
    render();
  }
  function modal(title, fields, save, submitLabel = "Save changes") {
    $("modal-title").textContent = title;
    $("modal-content").innerHTML = fields;
    $("modal-error").textContent = "";
    $("modal-submit").hidden = !save;
    $("modal-submit").textContent = submitLabel;
    $("modal").showModal();
    $("modal-form").onsubmit = async (e) => {
      e.preventDefault();
      if (!online) return;
      $("modal-submit").disabled = true;
      try {
        const result = await save(new FormData(e.target));
        $("modal").close();
        toast(Number.isInteger(result?.votes_approved) ? "Votes approved: " + result.votes_approved : result?.message || "Saved successfully.");
        await render();
        result?.afterSave?.();
      } catch (err) {
        $("modal-error").textContent = err.message;
      } finally {
        $("modal-submit").disabled = false;
      }
    };
  }
  const field = (label, name, value = "", type = "text") =>
    `<label class="field">${label}<input required maxlength="240" name="${name}" type="${type}" value="${esc(value)}"></label>`;

  // Use separate, repeatable fields for collaborators while preserving the
  // catalogue's backwards-compatible "Main Artist feat. Guest" representation.
  const featuredArtistRow = (value = "") =>
    '<div class="featured-artist-row">' +
    '<input name="featured_artists" aria-label="Featured artist" type="text" ' +
    'maxlength="240" autocomplete="off" placeholder="Featured artist name" value="' +
    esc(value) + '">' +
    '<button type="button" class="button secondary" data-action="featured-remove" ' +
    'aria-label="Remove featured artist">Remove</button></div>';
  const featuredArtistsFields = (value = "") => {
    const names = String(value || "").split(",").map((name) => name.trim()).filter(Boolean);
    return '<div class="field featured-artists-field"><span>Featured artists (optional)</span>' +
      '<div id="featured-artist-list" class="featured-artist-list">' +
      (names.length ? names.map(featuredArtistRow).join("") : featuredArtistRow()) +
      '</div><button type="button" class="button secondary featured-artist-add" ' +
      'data-action="featured-add">+ Add featured artist</button>' +
      '<small class="hint">Add each featured artist separately. AirVote combines ' +
      'the credits for display and AI vote matching.</small></div>';
  };
  const featuredArtistsPayload = (form) =>
    form.getAll("featured_artists").flatMap((value) => String(value).split(","))
      .map((value) => value.trim()).filter(Boolean).join(", ");
  function stationFormFields(station = {}) {
    const existing = Boolean(station.slug);
    const name = '<label class="field">Station name<input name="name" minlength="3" maxlength="100" required value="' +
      esc(station.name || "") + '" placeholder="e.g. Midlands Radio"></label>';
    const number = '<label class="field">Bird WhatsApp receiving number (optional during setup)' +
      '<input name="bird_number" inputmode="tel" maxlength="20" autocomplete="off" value="' +
      esc(station.bird_number || station.effective_bird_number || "") +
      '" placeholder="263790000000"></label>';
    const ownerships = (window.airvoteNetworkCompanies || [])
      .filter((company) => company.is_active)
      .map((company) => [company.slug, company.name]);
    const company = ownerships.length
      ? showSelectField("Broadcasting company (one licence covers all its stations)",
          "company_slug", ownerships,
          station.company_slug || ownerships[0][0])
      : '<p class="hint">Create an active broadcasting company in AirVote administration before adding stations.</p>';
    const logo = '<label class="field">Station logo HTTPS image URL (optional)' +
      '<input name="logo_url" type="url" maxlength="500" value="' +
      esc(station.logo_url || "") + '" placeholder="https://example.org/station-logo.png"></label>';
    const status = existing
      ? showSelectField("Station status", "station_active",
        [["false", "Disabled — setup / maintenance"], ["true", "Active — accept configured votes"]],
        String(Boolean(station.is_active)))
      : '<p class="hint">New stations are initially disabled. AirVote will generate a permanent station ID. Configure its chart shows and Bird number before activation.</p>';
    return '<div class="network-station-form">' +
      (existing ? '<p class="network-permanent-id"><strong>Permanent ID:</strong> ' +
        esc(station.slug) + ' <small>(cannot be changed)</small></p>' : "") +
      name + company + number + logo + status +
      '<p class="hint">The Bird number identifies the station; voting codes then identify each chart show. A number already reserved for another station cannot be reassigned here. Existing Railway-configured numbers remain connected until that configuration is retired.</p>' +
      '</div>';
  }
  const days = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];
  const showSelectField = (label, name, options, current) =>
    '<label class="field">' + esc(label) + '<select name="' + name + '">' +
    options.map((option) => '<option value="' + esc(option[0]) + '"' +
      (String(option[0]) === String(current) ? " selected" : "") + '>' +
      esc(option[1]) + '</option>').join("") +
    '</select></label>';
  function showFields(show = {}) {
    const weekdays = days.map((day, index) => [index, day]);
    const input = (label, name, value, type = "text", required = true) =>
      '<label class="field">' + esc(label) +
      '<input name="' + name + '" type="' + type + '" value="' + esc(value ?? "") + '"' +
      (name === "code" ? ' maxlength="16"' : name === "name" ? ' maxlength="120"' : "") +
      (type === "number" ? ' min="1" max="100"' : "") +
      (show.video_line && ["daily_limit", "chart_size"].includes(name) ? " readonly" : "") +
      (required ? " required" : "") + '></label>';
    return '<div class="show-form">' +
      '<p class="show-form-help">Programme codes must be unique within this station. Changes to a show do not move existing votes or rewrite saved charts.</p>' +
      '<fieldset class="show-form-section"><legend>Programme details</legend>' +
        '<div class="show-form-grid">' +
        input("Programme name", "name", show.name || "") +
        (show.video_line ? '<input type="hidden" name="code" value="VIDEO50"><p>WhatsApp 0719122204 · Artist - Song Title · No replies</p>' : input("Voting code (2–16 letters or numbers)", "code", show.code || "")) +
        input("Presenter (on-air name, optional)", "presenter_name", show.presenter_name || "", "text", false) +
        showSelectField("Chart type", "kind",
          show.video_line ? [["year_end", "Video Top 50 countdown"]] : [["weekly", "Regular weekly show"], ["year_end", "End-of-year Top 50"]], show.kind || "weekly") +
        input("Official chart size", "chart_size", show.chart_size || 20, "number") +
        input("Daily vote limit per listener", "daily_limit", show.daily_limit ?? 5, "number") +
        showSelectField("Voting schedule", "schedule_mode",
          [["weekly", "Repeating weekly"], ["manual", "Manual open / close"],
           ["campaign", "Fixed date range"]], show.schedule_mode || "weekly") +
        '</div>' +
      '</fieldset>' +
      '<fieldset class="show-form-section"><legend>Broadcast timetable (not voting hours)</legend>' +
        '<p class="show-form-caption">From the ZBC programme schedule. Do not use these times to open or close WhatsApp voting.</p>' +
        '<div class="show-form-grid">' +
        input("On-air start", "broadcast_start", show.broadcast_start || "", "time", false) +
        input("On-air end (optional)", "broadcast_end", show.broadcast_end || "", "time", false) +
        '</div></fieldset>' +
      '<fieldset class="show-form-section" data-show-mode="weekly">' +
        '<legend>Weekly voting hours</legend>' +
        '<p class="show-form-caption">Times use Zimbabwe local time.</p>' +
        '<div class="show-form-grid">' +
        showSelectField("Broadcast day", "broadcast_weekday", weekdays, show.broadcast_weekday ?? 5) +
        showSelectField("Opens on", "opens_weekday", weekdays, show.opens_weekday ?? 0) +
        input("Opening time", "opens_time", show.opens_time || "08:00", "time") +
        showSelectField("Closes on", "closes_weekday", weekdays, show.closes_weekday ?? 5) +
        input("Closing time", "closes_time", show.closes_time || "18:00", "time") +
        '</div>' +
      '</fieldset>' +
      '<fieldset class="show-form-section" data-show-mode="campaign">' +
        '<legend>Campaign voting dates</legend>' +
        '<p class="show-form-caption">Select the exact opening and closing dates, using Zimbabwe local time.</p>' +
        '<div class="show-form-grid">' +
        input("Campaign starts", "campaign_start",
          (show.campaign_start || "").slice(0, 16), "datetime-local", false) +
        input("Campaign ends", "campaign_end",
          (show.campaign_end || "").slice(0, 16), "datetime-local", false) +
        '</div>' +
      '</fieldset>' +
      '<fieldset class="show-form-section" data-show-mode="manual">' +
        '<legend>Manual voting</legend>' +
        '<label class="show-form-check"><input type="checkbox" name="manual_open" ' +
        (show.manual_open ? "checked" : "") + '> Allow votes while this programme is manually open</label>' +
      '</fieldset>' +
      '<fieldset class="show-form-section show-form-activation">' +
        '<legend>Programme availability</legend>' +
        (show.is_enabled ? '<label class="show-form-check">' +
          '<input type="checkbox" name="confirm_live_code_change">' +
          'I understand that changing the code while voting is open ' +
          'will require listeners to use the new code. Earlier votes will be preserved.' +
          '</label>' : "") +
        '<label class="show-form-check"><input type="checkbox" name="is_enabled" ' +
        (show.is_enabled ? "checked" : "") + '> Enable this programme to receive votes</label>' +
      '</fieldset>' +
      '</div>';
  }
  function syncShowFormVisibility() {
    const form = document.querySelector("#modal-content .show-form");
    if (!form) return;
    const kind = form.querySelector('[name="kind"]');
    const size = form.querySelector('[name="chart_size"]');
    const mode = form.querySelector('[name="schedule_mode"]');
    if (kind.value === "year_end") {
      size.value = "50";
      mode.value = "campaign";
    }
    size.readOnly = kind.value === "year_end";
    for (const option of mode.options) {
      option.disabled = kind.value === "year_end" && option.value !== "campaign";
    }
    form.querySelectorAll("[data-show-mode]").forEach((section) => {
      section.hidden = section.dataset.showMode !== mode.value;
    });
  }
  const showPayload = (fields, id = null) => ({
    id,
    name: fields.get("name"), code: fields.get("code").trim().toUpperCase(),
    presenter_name: fields.get("presenter_name") || "",
    broadcast_start: fields.get("broadcast_start") || "",
    broadcast_end: fields.get("broadcast_end") || "",
    kind: fields.get("kind"), schedule_mode: fields.get("schedule_mode"),
    chart_size: Number(fields.get("chart_size")),
    daily_limit: Number(fields.get("daily_limit")),
    broadcast_weekday: Number(fields.get("broadcast_weekday")),
    opens_weekday: Number(fields.get("opens_weekday")),
    closes_weekday: Number(fields.get("closes_weekday")),
    opens_time: fields.get("opens_time"), closes_time: fields.get("closes_time"),
    campaign_start: fields.get("campaign_start") || null,
    campaign_end: fields.get("campaign_end") || null,
    is_enabled: fields.has("is_enabled"), manual_open: fields.has("manual_open"),
    confirm_live_code_change: fields.has("confirm_live_code_change"),
  });
  document.addEventListener("click", async (e) => {
    const collection = e.target.closest("[data-collection]");
    if (collection) {
      catalogueCollection = collection.dataset.collection;
      pagination = 1;
      query = "";
      render();
      return;
    }
    const nav = e.target.closest("[data-page]");
    if (nav) {
      navigate(nav.dataset.page);
      return;
    }
    const b = e.target.closest("[data-action]");
    if (!b) return;
    const action = b.dataset.action,
      id = b.dataset.id;
    if (action === "save-station-voting") {
      const form = $("station-voting-form");
      if (!form || !online) return;
      const raw = form.querySelector('[name="station_daily_limit"]')?.value.trim();
      const limit = raw === "" ? null : Number(raw);
      const policy = form.querySelector('[name="repeat_song_policy"]')?.value;
      if (limit !== null && (!Number.isInteger(limit) || limit < 1 || limit > 100)) {
        toast("Station daily limit must be from 1 to 100, or blank.");
        return;
      }
      b.disabled = true;
      try {
        await api("workspace/intelligence/voting-policy", {
          station_daily_limit: limit,
          repeat_song_policy: policy,
        });
        toast("Station voting rules updated.");
        await render();
      } catch (error) {
        toast(error.message);
      } finally {
        b.disabled = false;
      }
      return;
    }
    if (action === "save-intelligence") {
      const form = $("intelligence-form");
      if (!form || !online) return;
      const get = (name) => form.querySelector('[name="' + name + '"]')?.value;
      const candidate = Number(get("shortlist_limit"));
      const artist = Number(get("retrieval_min_artist"));
      const title = Number(get("retrieval_min_title"));
      if (!Number.isInteger(candidate) || candidate < 5 || candidate > 24 ||
          !Number.isFinite(artist) || !Number.isFinite(title) ||
          artist < 0.55 || artist > 0.80 || title < 0.55 || title > 0.80) {
        toast("Check shortlist and retrieval thresholds before saving.");
        return;
      }
      b.disabled = true;
      try {
        await api("workspace/intelligence/save", {
          model_override: get("model_override"),
          shortlist_limit: candidate,
          retrieval_min_artist: artist,
          retrieval_min_title: title,
          cache_mode: get("cache_mode"),
        });
        toast("AI matching settings saved for this station.");
        await render();
      } catch (error) {
        toast(error.message);
      } finally {
        b.disabled = false;
      }
      return;
    }
    if (action === "featured-add") {
      const list = $("featured-artist-list");
      if (list) {
        list.insertAdjacentHTML("beforeend", featuredArtistRow());
        list.lastElementChild.querySelector("input")?.focus();
      }
      return;
    }
    if (action === "featured-remove") {
      b.closest(".featured-artist-row")?.remove();
      return;
    }
    if (action === "eligible-select") {
      selectedEditionId = Number(id);
      eligibilityResults = [];
      eligibilityQuery = "";
      eligibilitySearched = false;
      render();
      return;
    }
    if (action === "eligible-new") {
      const upcoming = eligibilityCreateDate || "";
      const weekday = days[eligibilityBroadcastDay] || "the broadcast day";
      modal("Create a chart edition",
        '<p class="eligible-modal-guide">Choose the broadcast date for <strong>' +
        esc(eligibilityShowName) + '</strong>. Weekly editions must fall on ' +
        esc(weekday) + '. You can prepare more eligible songs than the final chart positions.</p>' +
        field("Chart broadcast date", "chart_date", upcoming, "date"),
        async (fields) => {
          const result = await api("workspace/eligibility/create", {
            chart_show_id: selectedShowId, chart_date: fields.get("chart_date"),
          });
          selectedEditionId = result.edition.id;
          eligibilityQuery = "";
          eligibilityResults = [];
          eligibilitySearched = false;
        });
      return;
    }
    if (action === "eligible-find") {
      await findEligibleSongs();
      return;
    }
    if (action === "eligible-add" || action === "eligible-remove") {
      try {
        await api("workspace/eligibility/candidate", {
          edition_id: selectedEditionId,
          song_id: Number(id),
          action: action === "eligible-add" ? "add" : "remove",
        });
        await render();
      } catch (error) { toast(error.message); }
      return;
    }
    if (action === "eligible-import") {
      const editionId = selectedEditionId;
      modal("Add eligible songs from Excel",
        '<p>Upload an Excel workbook with Artist and Song title columns. Verified catalogue matches will be added to this draft. Duplicates are skipped.</p>' +
        '<label class="field">Workbook<input type="file" name="workbook" accept=".xlsx" required></label>',
        async (fields) => {
          fields.set("edition_id", editionId);
          const result = await api("workspace/eligibility/import", fields);
          return {afterSave: () => modal("Excel import results",
            "<p>" + num(result.added) + " added · " + num(result.duplicates) +
            " duplicates skipped · " + num(result.issues.length) + " rows need attention</p>" +
            result.issues.map(issue => "<div>" + esc(issue) + "</div>").join(""))};
        });
      return;
    }
    if (action === "eligible-suggest") {
      modal("Propose a new song",
        field("Main artist", "artist") + featuredArtistsFields() +
        field("Song title", "title") +
        '<label class="field">Release details (optional)<textarea name="notes" maxlength="500"></textarea></label>',
        (fields) => api("workspace/eligibility/suggest", {
          edition_id: selectedEditionId, artist: fields.get("artist"),
          featured_artists: featuredArtistsPayload(fields),
          title: fields.get("title"), notes: fields.get("notes") || "",
        }));
      return;
    }
    if (action === "eligible-submit") {
      modal("Publish for new votes",
        "<p>The list applies to votes received from publication onward for this edition. Earlier votes keep their original eligibility, including messages still being processed. The published list is locked.</p>",
        () => api("workspace/eligibility/submit", {
          new_votes_only: true,
          edition_id: selectedEditionId,
        }));
      return;
    }
    if (action === "eligible-proposal-accept" || action === "eligible-proposal-reject") {
      const accept = action === "eligible-proposal-accept";
      modal(accept ? "Link to a verified catalogue song" : "Reject proposed song",
        accept
          ? '<p class="eligible-modal-guide">Search for the artist or title, ' +
            'then choose the matching verified recording. If it is missing, ' +
            'verify it in Song catalogue first. Never link an unrelated recording.</p>' +
            '<label class="field">Search verified catalogue' +
            '<input type="search" id="eligible-proposal-query" autocomplete="off"' +
            ' maxlength="100" placeholder="Artist or song title"></label>' +
            '<button class="button secondary" type="button"' +
            ' data-action="eligible-proposal-find">Search verified songs</button>' +
            '<div class="eligible-proposal-matches" id="eligible-proposal-results">' +
            '<p>Search to choose a verified song.</p></div>' +
            '<p class="eligible-proposal-selected" id="eligible-proposal-selection">No song selected</p>' +
            '<input type="hidden" name="song_id" id="eligible-proposal-song-id">'
          : '<p class="eligible-modal-guide">The proposal will be marked rejected ' +
            'and retained in the review history.</p>',
        (fields) => {
          const songId = Number(fields.get("song_id"));
          if (accept && (!Number.isSafeInteger(songId) || songId <= 0))
            throw new Error("Search for and select a verified song before linking.");
          return api("workspace/eligibility/suggestion/review", {
            suggestion_id: Number(id), action: accept ? "accept" : "reject",
            ...(accept ? {song_id: songId} : {}),
          });
        });
      return;
    }
    if (action === "eligible-proposal-find") {
      clearTimeout(proposalSearchTimer);
      await findProposalMatches(++proposalSearchSequence);
      return;
    }
    if (action === "eligible-proposal-select") {
      const match = (window.eligibleProposalMatches || []).find(
        (item) => String(item.id) === String(id)
      );
      if (!match) return;
      document.getElementById("eligible-proposal-song-id").value = String(match.id);
      const selected = document.getElementById("eligible-proposal-selection");
      selected.textContent = "Selected: " + match.artist + " – " + match.title;
      selected.classList.add("is-selected");
      return;
    }
    if (action === "presenter-assign" || action === "presenter-reassign") {
      const options = showsCache.filter((item) =>
        item.kind !== "legacy" && !item.is_archived
      ).map((item) => [item.id, item.name]);
      if (!options.length) { toast("Create a chart show first."); return; }
      modal("Assign presenter to programme",
        showSelectField("Chart show", "chart_show_id", options, options[0][0]) +
        '<p class="hint">Only the central administrator can change this assignment. The new programme takes effect on the next request.</p>',
        (fields) => api("workspace/presenters/assign", {
          user_id: Number(id), chart_show_id: Number(fields.get("chart_show_id")),
        }));
      return;
    }
    if (action === "show-select") {
      selectedShowId = Number(id);
      chartPeriod = "weekly";
      navigate("overview");
      return;
    }
    if (action === "video-nominee") {
      modal("Add a video to the catalogue",
        field("Artist, including featured credits", "artist") + field("Song title", "title") +
        field("Credited Zimbabwean artist", "credit") + field("YouTube video link", "video_url") +
        field("Official YouTube release date", "released_on", "", "date") +
        '<p class="hint">Confirm the credited Zimbabwean artist and the 2026 release on the official video. You can then verify its write-in votes in Incoming votes.</p>',
        fields => api("workspace/video-nominees/add", Object.fromEntries(fields)));
      return;
    }
    if (action === "show-new" || action === "show-edit" || action === "show-duplicate") {
      const source = showsCache.find((item) => item.id === Number(id));
      const edit = action === "show-edit";
      const initial = action === "show-new" ? {} :
        action === "show-duplicate"
          ? {...source, name: "Copy of " + source.name, code: "", is_enabled: false,
             manual_open: false}
          : source;
      if (edit && !source) return;
      modal(edit ? "Edit chart show" :
            action === "show-duplicate" ? "Duplicate chart show settings" : "Create chart show",
            showFields(initial),
            (fields) => api("workspace/shows/save",
              showPayload(fields, edit ? Number(id) : null)));
      syncShowFormVisibility();
      return;
    }
    if (action === "show-close") {
      const show = showsCache.find((item) => item.id === Number(id));
      if (!show || !show.accepting) return;
      const next = show.schedule_mode === "weekly"
        ? "The programme will reopen automatically at the next scheduled weekly window."
        : show.schedule_mode === "campaign"
          ? "This campaign will end now rather than on its original closing date."
          : "Voting will stay closed until manually reopened in Edit settings.";
      modal("Close voting now — " + show.name,
        "<p>New votes will stop immediately. Votes already received remain preserved.</p><p>" +
        (show.video_line
          ? "Super Admin must publish the final video countdown."
          : "The verified chart will be saved automatically in Chart archives after pending processing finishes.") +
        "</p><p>" + esc(next) + "</p>",
        () => api("workspace/shows/close", {id: Number(id)}), "Close voting now");
      return;
    }
    if (action === "show-archive") {
      const show = showsCache.find((item) => item.id === Number(id));
      if (!show) return;
      modal("Archive " + show.name,
        "<p>This will stop new voting for the programme and hide it from the active list. All votes and published chart archives remain permanently intact.</p>",
        () => api("workspace/shows/archive", {id: Number(id)}));
      return;
    }
    if (action === "custom-countdown" && permissions.is_admin) {
      const showId = selectedShowId;
      const pins = activeCustomCountdown?.pins || [];
      const labels = pins.map(pin => pin.artist + " | " + pin.title).join("\n");
      modal("Configure custom countdown",
        '<p>Pin songs in broadcast order, one title per line. Remaining positions follow the selected score basis. This does not change the vote ledger or the automatic chart.</p>' +
        '<label class="field">Pinned song order<textarea required rows="12" name="titles">' + esc(labels) + '</textarea></label>' +
        '<p class="hint">For ambiguous titles use Artist | Song.</p>' +
        '<label class="field">Score basis<select name="score_basis"><option value="verified">Verified listener votes</option><option value="chart_score"' + (activeCustomCountdown?.score_basis === "chart_score" ? " selected" : "") + '>Existing chart scores (including adjustments)</option></select></label>' +
        '<label class="field">Points multiplier<input name="multiplier" type="number" min="1" max="10" required value="' +
        num(activeCustomCountdown?.multiplier || 1) + '"></label>',
        fields => api("workspace/custom-countdown", {
          show_id: showId,
          titles: String(fields.get("titles")).split(/\r?\n/).map(s => s.trim()).filter(Boolean),
          multiplier: Number(fields.get("multiplier")),
          score_basis: String(fields.get("score_basis")),
        }));
      return;
    }
    if (action === "station-multiplier" && permissions.is_admin) {
      const options = Array.from({length: 10}, (_, i) =>
        '<option value="' + (i + 1) + '"' +
        (activeVoteMultiplier === i + 1 ? ' selected' : '') +
        '>×' + (i + 1) + (i === 0 ? ' — standard, no weighting' : '') +
        '</option>'
      ).join("");
      modal("Station vote multiplier",
        '<p class="hint">This applies to the station currently selected by the administrator, across all its chart shows. Actual received votes stay unchanged; chart scores are multiplied. Changing the setting updates live score displays, but not saved chart archives.</p>' +
        '<label class="field">Score multiplier<select name="multiplier" required>' + options + '</select></label>' +
        '<p class="hint">Example: 10 verified votes with ×2 produces 20 chart points, while the vote count remains 10.</p>',
        (fields) => api("workspace/shows/multiplier", {
          multiplier: Number(fields.get("multiplier")),
        })
      );
      return;
    }
    if (action === "show-policy") {
      modal(showPolicyEnabled ? "Disable mandatory voting codes" : "Enable mandatory voting codes",
        "<p>When codes are required, unrecognised messages will be held for review with no WhatsApp reply. Announce the voting codes before enabling this rule.</p>",
        () => api("workspace/shows/routing", {require_codes: !showPolicyEnabled}));
      return;
    }
    if (action === "nfm50-cutoff-preview") {
      const cutoff = Number(document.getElementById("nfm50-cutoff").value);
      if (!Number.isSafeInteger(cutoff) || cutoff < 1) return toast("Enter a positive receipt number.");
      await previewNfm50(cutoff);
      return;
    }
    if (["power40-recovery", "power-reconcile", "power-song-review"].includes(action)) {
      if (recoveryRunning) return;
      recoveryRunning = true;
      const status = $("power40-status");
      const reconcile = action === "power-reconcile";
      const songQueue = action === "power-song-review";
      const key = songQueue ? "airvote.power.songs" : reconcile ? "airvote.power.routing" : "airvote.power40.recovery";
      try {
        let id = Number(sessionStorage.getItem(key));
        if (!id) {
          const plan = await api("workspace/power40/recovery", songQueue ? {song_queue: true} : {reconcile});
          id = plan.run_id;
          sessionStorage.setItem(key, String(id));
        }
        let result;
        do {
          result = await api("workspace/power40/recovery", songQueue ? {run_id: id, song_queue: true} : {run_id: id});
          status.textContent = "Run " + id + " · " + Object.entries(result.counts)
            .map(([label, count]) => label + " " + num(count)).join(" · ");
        } while (!result.done);
        sessionStorage.removeItem(key);
        const outcomes = Object.entries(result.intake_outcomes)
          .map(([label, count]) => label + " " + num(count)).join(" · ");
        status.textContent = "Recovery complete. " + status.textContent +
          (outcomes ? " · Verification at completion: " + outcomes : "");
      } finally {
        recoveryRunning = false;
      }
      return;
    }
    if (action === "nfm50-preview") {
      await previewNfm50();
      return;
    }
    if (action === "recovery-audit") {
      const audit = await api("workspace/unassigned/recovery-audit");
      const rows = [
        ["Original receipts", audit.original_receipts], ["Additional counted ballots", audit.counted],
        ["Overlap with other ballots", audit.overlapping], ["Missing from period", audit.missing_from_period],
        ...Object.entries(audit.statuses), ["Station multiplier", audit.multiplier],
        ["All song totals reconcile", audit.all_totals_reconcile ? "Yes" : "No"]
      ];
      const auditRow = values => "<tr>" + values.map(v => "<td>" + esc(String(v)) + "</td>").join("") + "</tr>";
      modal("Recovered ballot audit", table(["Measure", "Result"], rows.map(auditRow)) +
        table(["Song", "Artist", "Counted ballots", "Chart base", "Adjustment", "Displayed"],
          audit.targets.map(r => auditRow([r.title, r.artist, r.ballots, r.chart_base, r.bonus, r.displayed]))), null);
      return;
    }
    if (action === "recover-held" || action === "recover-suggestions") {
      await scanHeld(false, action === "recover-suggestions");
      return;
    }
    if (action === "show-dismiss") {
      const item = (window.studioUnassigned || []).find((row) => row.id === Number(id));
      if (!item) return;
      modal("Dismiss unassigned vote",
        "<p>This message will not count in any chart. The action will be recorded in the audit log.</p>",
        () => api("workspace/unassigned/dismiss", {id: Number(id)}));
      return;
    }
    if (action === "sender-spam" || action === "sender-unassigned") {
      const queue = action === "sender-spam" ? "spam" : "unassigned";
      const rows = queue === "spam" ? window.studioSpam : window.studioUnassigned;
      const item = rows?.find(row => row.id === Number(id));
      if (!item?.sender_action) return;
      const block = item.sender_action === "block";
      modal((block ? "Block " : "Unblock ") + item.listener + " across all ZBC stations?",
        "<p>" + (block ? "Stop future votes from this phone number for every station and chart show."
          : "Allow future votes from this phone number under the usual voting rules.") +
        "</p><p>" + esc(item.text) + "</p>",
        () => api("workspace/sender-block", {queue, id: item.id, action: item.sender_action}));
      return;
    }
    if (action === "spam-release" || action === "spam-dismiss") {
      const item = (window.studioSpam || []).find((row) => row.id === Number(id));
      if (!item) return;
      const release = action === "spam-release";
      modal(release ? "Release flagged vote" : "Dismiss flagged vote",
        '<p class="hint"><strong>Reason:</strong> ' +
          esc(item.reason.replaceAll("_", " ")) +
          ' · <strong>Chart show:</strong> ' + esc(item.show) +
          '</p><p class="hint">' + esc(item.text) + '</p>' +
          '<p>' + (release
            ? "Confirm this submission is legitimate. It will then enter the normal duplicate-limit and AI verification pipeline. It is not automatically counted or approved."
            : "Dismiss this suspicious message without adding a vote. The decision will be recorded in the station audit log.") +
          '</p>',
        () => api("workspace/spam/review", {
          id: Number(id), action: release ? "release" : "dismiss",
        }));
      return;
    }
    if (action === "unassigned-page") {
      unassignedPage = Number(id);
      await render();
      document.getElementById("show-unassigned-title")?.scrollIntoView({block: "start"});
      return;
    }
    if (action === "show-assign") {
      const item = (window.studioUnassigned || []).find((row) => row.id === Number(id));
      if (!item) return;
      const options = showsCache.filter((show) =>
        show.kind !== "legacy" && !show.is_archived
      ).map((show) => [show.id, show.name + " (" + show.code + ")"]);
      if (!options.length) { toast("Create a chart show first."); return; }
      modal("Assign unrecognised vote",
        '<p class="hint">Review the exact song before assigning. Only shows open when this message was received can accept it.</p>' +
        (item.suggestion ? '<p>Suggested from the ' + esc(item.suggestion.basis) + ': <strong>' +
          esc(item.suggestion.vote_text) + '</strong></p><p>Original: ' + esc(item.text) + '</p>' +
          (item.suggestion.alternatives.length ? '<p>Also possible: ' +
            item.suggestion.alternatives.map(esc).join(' / ') + '</p>' : '') : '') +
        showSelectField("Chart show", "show_id", item.suggestion && !item.suggestion.clear_route ?
          [["", "Choose the intended programme"], ...options] : options,
          item.suggestion ? (item.suggestion.clear_route ? item.suggestion.show_id : "") : options[0][0]) +
        field("Song vote (remove incorrect code)", "vote_text", item.suggestion?.vote_text || item.text),
        (fields) => api("workspace/unassigned/assign", {
          id: Number(id), show_id: Number(fields.get("show_id")),
          vote_text: fields.get("vote_text"),
        }));
      return;
    }
    if (action === "next" || action === "previous") {
      pagination += action === "next" ? 1 : -1;
      render();
      return;
    }
    if (!online) return;
    if (action === "archive") {
      try {
        const d = await api("chart/" + id);
        modal(
          (d.chart.is_year_end ? "Year-end Top 50" : "Top " + d.chart.chart_size) + " · " + (d.chart.chart_date || d.chart.week_end),
          `<p class="hint">Voting period: ${esc(d.chart.week_start)} to ${esc(d.chart.week_end)}. Saved ${esc(new Date(d.chart.finalized_at).toLocaleString())}.</p>` +
            (d.custom_countdown ? customCountdownTable(d.custom_countdown) : chartMovementSummary(d.entries, d.chart.comparison) + chart(d.entries, d.chart.comparison)) +
            (permissions.can_export !== false ? `<a class="button secondary" href="/api/workspace/export?archive=${id}${d.custom_countdown ? "&custom=1" : ""}">Save ${d.custom_countdown?.score_basis === "broadcast" ? "countdown" : d.custom_countdown ? "custom countdown" : "Excel sheet"}</a>` : ""),
          null,
        );
      } catch (err) {
        toast(err.message);
      }
      return;
    }
    if (action === "network-company-new") {
      modal("Register broadcasting company",
        '<div class="network-station-form">' +
        field("Company legal name", "name", "", "text") +
        '<p class="hint">AirVote creates a permanent company identifier. Kuiper Data Labs issues ONE signed company licence covering all its stations.</p></div>',
        async (fields) => {
          await api("workspace/companies/create", { name: fields.get("name") });
        });
      return;
    }
    if (action === "network-station-new") {
      modal("Create a radio station", stationFormFields(),
        async (fields) => {
          const result = await api("workspace/stations/create", {
            name: fields.get("name"),
            company_slug: fields.get("company_slug") || "",
            bird_number: fields.get("bird_number") || "",
            logo_url: fields.get("logo_url") || "",
          });
          const select = $("station-select");
          if (select && result.station && !Array.from(select.options).some(
            (option) => option.value === result.station.slug
          )) {
            select.add(new Option(result.station.name, result.station.slug));
          }
        });
      return;
    }
    if (action === "network-station-edit") {
      const station = (window.airvoteNetworkStations || []).find(
        (item) => item.slug === id
      );
      if (!station) { toast("Station is no longer available."); return; }
      modal("Configure " + station.name, stationFormFields(station),
        async (fields) => {
          const result = await api("workspace/stations/update", {
            slug: station.slug, name: fields.get("name"),
            company_slug: fields.get("company_slug") || station.company_slug,
            bird_number: fields.get("bird_number") || "",
            logo_url: fields.get("logo_url") || "",
            is_active: fields.get("station_active") === "true",
          });
          const option = Array.from($("station-select")?.options || []).find(
            (item) => item.value === result.station.slug
          );
          if (option) option.textContent = result.station.name;
          if (result.station.slug === $("station-select")?.value) {
            for (const heading of document.querySelectorAll(".station strong, .mobile-station-name")) {
              heading.textContent = result.station.name;
            }
            for (const logo of document.querySelectorAll(".station-logo img[data-logo-fallback]")) {
              logo.src = result.station.logo_url || logo.dataset.logoFallback;
            }
          }
        });
      return;
    }
    if (action === "admin-station") {
      $("station-select").value = id;
      $("station-select").dispatchEvent(new Event("change"));
      return;
    }
    if (action === "go-review") { navigate("review"); return; }
    if (action === "approve-account") {
      modal("Approve station access", "<p>Allow this account to sign in and view its assigned station? Song moderation remains administrator-only.</p>", () => api(`workspace/accounts/${id}/approve`, {}));
      return;
    }
    if (action === "publish" || action === "publish-year") {
      const show = showsCache.find((item) => item.id === selectedShowId);
      const annual = action === "publish-year" || show?.kind === "year_end";
      modal(
        show?.video_line ? "Publish Video Top 50" : annual ? "Save December Top 50" : show?.kind === "legacy" ? "Save Saturday chart" : "Publish chart show",
        field(show?.video_line ? "Final voting date (Zimbabwe time)" : annual ? "Publication date (December)" : "Chart broadcast date", "chart_date", "", "date") +
          (annual ? '<input type="hidden" name="size" value="50">' :
            show?.kind === "legacy"
              ? '<label class="field">Chart size<select name="size"><option>20</option><option>50</option><option>100</option></select></label>'
              : '<input type="hidden" name="size" value="' + show.chart_size + '"><p class="hint">Configured chart size: Top ' + show.chart_size + '</p>') +
          `<p class="hint">${annual ? "Counts verified votes received during the configured annual campaign, up to the selected publication date." : show?.kind === "legacy" ? "Counts verified votes from Monday through Sunday." : "Counts eligible verified votes in the seven days leading up to this show's broadcast date."} Finish reviewing and processing votes first. Published results cannot be rewritten.</p>`,
        (f) => api("workspace/publish", {...Object.fromEntries(f), show_id: selectedShowId, kind: annual ? "year_end" : "weekly"}),
      );
      return;
    }
    if (action === "record-vote") {
      const requestId = crypto.randomUUID();
      modal("Record a listener vote",
        field("Listener reference", "listener") + field("Artist - Song", "text") +
        '<p class="hint">Use the same reference for the same listener. Daily limits and duplicate rules apply. This creates a real manual vote for the selected station. New songs need review before charting.</p>',
        f => api("workspace/votes", {...Object.fromEntries(f), show_id: selectedShowId, request_id: requestId}));
      return;
    }
    if (action === "station-password") {
      modal("Set password for this station",
        field("New station password (12–128 characters)", "password", "", "password") +
        '<p class="hint">Share it only with authorised station staff. Changing it revokes their existing switches to this station. Administrators do not need this password.</p>',
        f => api("workspace/station-password", Object.fromEntries(f)));
      return;
    }
    if (action === "retry") {
      modal(
        "Retry failed jobs",
        "<p>Retry failed intake, matching and reply jobs. Replies with unknown delivery outcomes are excluded.</p>",
        () => api("workspace/retry", {}),
      );
      return;
    }
    const song = (window.studioSongs || []).find((s) => s.id === Number(id));
    if (action === "edit" || action === "add") {
      modal(
        action === "add" ? "Add song" : "Edit song",
        field("Main artist", "artist", song?.primary_artist ?? song?.artist) +
          featuredArtistsFields(song?.featured_artists) +
          field("Song title", "title", song?.title),
        (f) =>
          api(
            action === "add"
              ? "workspace/songs/add"
              : `workspace/songs/${id}/review`,
            { ...Object.fromEntries(f), featured_artists: featuredArtistsPayload(f),
              action: "edit" },
          ),
      );
      return;
    }
    if (action === "vote-reject") {
      modal("Reject vote", "<p>Exclude this ballot from the live count?</p>",
        () => api(`votes/${id}/review`, {action: "reject"}));
      return;
    }
    const ballotAction = ["vote-edit", "vote-merge", "vote-verify"].includes(action);
    if (action === "merge" || ballotAction) {
      modal(
        ballotAction ? "Select the verified song for this vote" : "Merge into a verified song",
        '<p class="hint">Search for the correct song. Its votes will be combined with this entry.</p><label class="field">Search artist or title<input id="merge-search" autocomplete="off" placeholder="Start typing an artist or song"></label><label class="field">Verified song<select required name="target_id" id="merge-target"><option value="">Search to choose a song</option></select></label>',
        (f) =>
          ballotAction
            ? api(`votes/${id}/${action === "vote-merge" ? "merge" : "review"}`,
                {action: action.slice(5), target_song_id: Number(f.get("target_id"))})
            : api(`workspace/songs/${id}/review`, {action, target_id: Number(f.get("target_id"))}),
      );
      let sequence = 0,
        debounce;
      $("merge-search").oninput = () => {
        clearTimeout(debounce);
        const seq = ++sequence;
        const typed = $("merge-search").value.trim();
        if (!typed) {
          $("merge-target").innerHTML = '<option value="">Start typing to find a song</option>';
          return;
        }
        $("merge-target").innerHTML = '<option value="">Searching…</option>';
        debounce = setTimeout(async () => {
          try {
            const d = await api(
              "workspace/songs?status=verified&q=" +
                encodeURIComponent(typed),
            );
            if (seq !== sequence || !$("modal").open || !$("merge-search") ||
                $("merge-search").value.trim() !== typed) return;
            const options = d.items.filter((r) => ballotAction || r.id !== Number(id));
            $("merge-target").innerHTML =
              '<option value="">' +
              (options.length ? "Choose a song" : "No verified matches") +
              "</option>" +
              options
                .map(
                  (r) =>
                    `<option value="${r.id}">${esc(r.artist)} — ${esc(r.title)}</option>`,
                )
                .join("");
          } catch (err) {
            if ($("modal").open) $("modal-error").textContent = err.message;
          }
        }, 300);
      };
      return;
    }
    modal(
      action === "verified" ? "Verify song" : "Reject song",
      `<p>${esc(song?.artist)} – ${esc(song?.title)}</p><p>This updates the current totals and creates an audit record.</p>`,
      () => api(`workspace/songs/${id}/review`, { action }),
    );
  });
  document.addEventListener("change", (e) => {
    if (e.target.closest("#modal-content .show-form") &&
        ["kind", "schedule_mode"].includes(e.target.name)) {
      syncShowFormVisibility();
    }
    if (e.target.id === "overview-period") {
      if (e.target.querySelector('option[value="annual"]')) powerAnnualReportPeriod = e.target.value;
      else reportPeriod = e.target.value;
      render();
      return;
    }
    if (e.target.id === "write-ins-only") {
      writeInsOnly = e.target.checked;
      pagination = 1;
      render();
      return;
    }
    if (e.target.id === "catalogue-year") {
      catalogueYear = e.target.value;
      pagination = 1;
      render();
      return;
    }
    if (e.target.id === "eligibility-show-select") {
      selectedShowId = Number(e.target.value);
      selectedEditionId = null;
      eligibilityResults = [];
      eligibilityQuery = "";
      eligibilitySearched = false;
      render();
      return;
    }
    if (e.target.id === "chart-show-select") {
      if (page === "archives") archiveShowId = Number(e.target.value) || null;
      if (e.target.value) selectedShowId = Number(e.target.value);
      chartPeriod = "weekly";
      pagination = 1;
      render();
    }
  });
  async function findEligibleSongs(searchSequence = ++eligibleSearchSequence) {
    const input = document.getElementById("eligible-search-input");
    if (!input || page !== "eligibility") return;
    const text = input.value;
    const q = text.trim();
    eligibilityQuery = text;
    if (!q) {
      eligibilityResults = [];
      eligibilitySearched = false;
      await render();
      return;
    }
    try {
      const result = await api("workspace/eligibility/search?q=" +
        encodeURIComponent(q) + "&page=1");
      // An older request must never overwrite more recently typed text.
      if (searchSequence !== eligibleSearchSequence || !input.isConnected ||
          page !== "eligibility" || input.value !== text) return;
      eligibilityResults = result.items || [];
      eligibilitySearched = true;
      await render();
    } catch (error) {
      if (searchSequence === eligibleSearchSequence && input.isConnected)
        toast(error.message);
    }
  }

  async function findProposalMatches(searchSequence = ++proposalSearchSequence) {
    const input = document.getElementById("eligible-proposal-query");
    const results = document.getElementById("eligible-proposal-results");
    if (!input || !results || !$("modal").open) return;
    const text = input.value.trim();
    window.eligibleProposalMatches = [];
    if (!text) {
      results.innerHTML = "<p>Start typing to find a verified song.</p>";
      return;
    }
    results.innerHTML = "<p>Searching verified songs…</p>";
    try {
      const d = await api("workspace/songs?status=verified&q=" +
        encodeURIComponent(text) + "&page=1");
      if (searchSequence !== proposalSearchSequence || !input.isConnected ||
          !$("modal").open || input.value.trim() !== text) return;
      const songs = d.items || [];
      window.eligibleProposalMatches = songs;
      results.innerHTML = songs.length
        ? songs.map((item) =>
            '<div class="eligible-proposal-option"><span><strong>' +
            esc(item.title) + '</strong><small>' + esc(item.artist) +
            '</small></span><button class="button secondary" type="button"' +
            ' data-action="eligible-proposal-select" data-id="' +
            Number(item.id) + '">Choose</button></div>').join("")
        : "<p>No verified catalogue match. Verify the song in Song catalogue first.</p>";
    } catch (error) {
      if (searchSequence === proposalSearchSequence && input.isConnected &&
          $("modal").open)
        results.textContent = error.message;
    }
  }
  // Debounce requests to protect Railway during radio show peaks. All of
  // these inputs work automatically; the forms remain for keyboard fallback.
  document.addEventListener("input", (event) => {
    const input = event.target;
    if (input.id === "live-record-search" &&
        ["incoming", "catalogue", "review"].includes(page)) {
      query = input.value;
      pagination = 1;
      generation++;
      reader?.abort();
      clearTimeout(liveSearchTimer);
      liveSearchTimer = setTimeout(() => {
        if (input.isConnected && $("live-record-search") === input)
          render();
      }, 260);
      return;
    }
    if (input.id === "archive-year-search" && page === "archives") {
      query = input.value;
      generation++;
      reader?.abort();
      clearTimeout(liveSearchTimer);
      // An incomplete year is not a meaningful chart filter; wait for 4 digits.
      if (!query || /^\d{4}$/.test(query)) {
        liveSearchTimer = setTimeout(() => {
          if (input.isConnected && $("archive-year-search") === input)
            render();
        }, 260);
      }
      return;
    }
    if (input.id === "eligible-search-input" && page === "eligibility") {
      eligibilityQuery = input.value;
      generation++;
      reader?.abort();
      const seq = ++eligibleSearchSequence;
      clearTimeout(eligibleSearchTimer);
      eligibleSearchTimer = setTimeout(() => {
        if (input.isConnected && $("eligible-search-input") === input)
          findEligibleSongs(seq);
      }, 260);
      return;
    }
    if (input.id === "eligible-proposal-query") {
      const seq = ++proposalSearchSequence;
      clearTimeout(proposalSearchTimer);
      const chosen = $("eligible-proposal-song-id");
      if (chosen) chosen.value = "";
      const description = $("eligible-proposal-selection");
      if (description) {
        description.textContent = "No song selected";
        description.classList.remove("is-selected");
      }
      proposalSearchTimer = setTimeout(() => {
        if (input.isConnected && $("eligible-proposal-query") === input)
          findProposalMatches(seq);
      }, 260);
    }
  });

  document.addEventListener("input", event => {
    const form = event.target.closest("#chart-options");
    if (form) form.dataset.editing = "true";
  });
  document.addEventListener("submit", (e) => {
    if (e.target.id === "eligible-search-form") {
      e.preventDefault();
      clearTimeout(eligibleSearchTimer);
      findEligibleSongs(++eligibleSearchSequence);
      return;
    }
    if (e.target.id === "chart-options") {
      e.preventDefault();
      delete e.target.dataset.editing;
      const values = new FormData(e.target);
      chartSize = Number(values.get("size"));
      chartPeriod = values.get("period");
      render();
    }
    if (e.target.id === "search-form") {
      e.preventDefault();
      clearTimeout(liveSearchTimer);
      query = new FormData(e.target).get("q");
      if (page === "archives" && query && !/^\d{4}$/.test(query)) {
        toast("Enter a complete four-digit year.");
        return;
      }
      pagination = 1;
      render();
    }
  });
  const stationForm = $("station-switch-form");
  if (stationForm) {
    $("station-select").addEventListener("change", () => {
      const selected = $("station-select").value;
      if (selected === stationForm.dataset.current) return;
      if (stationForm.dataset.admin === "true") { stationForm.requestSubmit(); return; }
      $("destination-station").value = selected;
      $("station-destination-label").textContent = "Enter the password for " + $("station-select").selectedOptions[0].textContent + ".";
      $("station-password").value = "";
      $("station-dialog").showModal();
      $("station-password").focus();
    });
    $("station-dialog").addEventListener("close", () => { $("station-select").value = stationForm.dataset.current; });
    $("cancel-station").onclick = () => $("station-dialog").close();
  }
  $("menu-toggle").onclick = () => {
    setMobileNavigation(!$("sidebar").classList.contains("open"));
    if ($("sidebar").classList.contains("open")) $("sidebar-close").focus({ preventScroll: true });
  };
  $("sidebar-close").onclick = () => setMobileNavigation(false, true);
  $("sidebar-backdrop").onclick = () => setMobileNavigation(false, true);
  $("close-modal").onclick = $("cancel-modal").onclick = () =>
    $("modal").close();
  document.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && e.target.id === "eligible-proposal-query") {
      e.preventDefault();
      clearTimeout(proposalSearchTimer);
      findProposalMatches(++proposalSearchSequence);
      return;
    }
    if (e.key === "Enter" && e.target.id === "merge-search") {
      // Enter must never submit an unselected song-merging decision.
      e.preventDefault();
      return;
    }
    if (e.key === "Escape" && $("sidebar").classList.contains("open")) {
      setMobileNavigation(false, true);
    }
  });
  window.addEventListener("resize", () => {
    if (window.innerWidth > 700 && $("sidebar").classList.contains("open")) {
      setMobileNavigation(false);
    }
  });
  window.addEventListener("online", render);
  window.addEventListener("offline", () => status(false));
  const requestedSection = new URLSearchParams(location.search).get("section");
  if (editor) page = "eligibility";
  const initialSection = requestedSection;
  if (!document.body.hasAttribute("data-server-workspace") && initialSection &&
      (Object.hasOwn(titles, initialSection) && [...document.querySelectorAll(".nav-item[data-page]")].some(item => item.dataset.page === initialSection)
       || (adminSections.includes(initialSection) || initialSection === "presenters") && document.querySelector(".nav-item[data-page=administration]"))) {
    navigate(initialSection);
  } else {
    render();
  }

})();

