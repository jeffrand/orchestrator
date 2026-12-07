/* PromptSwap client application — zero-dependency modern web UI */

const state = {
  apps: [],
  categories: [],
  categoriesAll: [],
  modelsAll: [],
  stats: null,
  selectedSlug: null,
  selectedApp: null,
  query: "",
  category: "All",
  appSort: "popular",
  promptSort: "top",
  expandedPrompts: new Set(),
  openFillers: new Set(),
  varValues: new Map(), // promptId -> { varName: value }
};

const VOTER_STORAGE_KEY = "promptswap_voter_id";

function getClientVoterId() {
  try {
    let id = localStorage.getItem(VOTER_STORAGE_KEY);
    if (!id) {
      id = `u_${Math.random().toString(36).slice(2)}${Date.now().toString(36)}`;
      localStorage.setItem(VOTER_STORAGE_KEY, id);
    }
    return id;
  } catch {
    return "u_ephemeral";
  }
}

const CLIENT_VOTER_ID = getClientVoterId();

async function apiFetch(relPath, options = {}) {
  const headers = {
    "X-Voter-Id": CLIENT_VOTER_ID,
    ...(options.headers || {}),
  };
  if (options.body && !headers["Content-Type"]) {
    headers["Content-Type"] = "application/json";
  }
  const resp = await fetch(relPath, { ...options, headers });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(data.error || `Request failed (${resp.status})`);
  }
  return data;
}

function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function monogram(name) {
  const parts = String(name || "A").trim().split(/\s+/);
  if (parts.length >= 2) {
    return (parts[0][0] + parts[1][0]).toUpperCase();
  }
  return String(name || "AP").slice(0, 2).toUpperCase();
}

function renderPromptBodyHtml(prompt) {
  const values = state.varValues.get(prompt.id) || {};
  const escaped = escapeHtml(prompt.prompt_body);
  return escaped.replace(/\{\{\s*([a-zA-Z0-9_ -]{1,40})\s*\}\}/g, (_, rawName) => {
    const key = rawName.trim();
    const filled = values[key];
    if (filled && filled.trim()) {
      return `<span class="prompt-var">${escapeHtml(filled)}</span>`;
    }
    return `<span class="prompt-var">{{${escapeHtml(key)}}}</span>`;
  });
}

function getFilledPromptText(prompt) {
  const values = state.varValues.get(prompt.id) || {};
  return String(prompt.prompt_body).replace(
    /\{\{\s*([a-zA-Z0-9_ -]{1,40})\s*\}\}/g,
    (match, rawName) => {
      const key = rawName.trim();
      const filled = values[key];
      return filled && filled.trim() ? filled : match;
    }
  );
}

let toastTimer = null;
function showToast(message) {
  const region = document.getElementById("toastRegion");
  if (!region) return;
  region.innerHTML = "";
  const el = document.createElement("div");
  el.className = "toast";
  el.textContent = message;
  region.append(el);
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    region.innerHTML = "";
  }, 3400);
}

/* ---------- Theme Toggle (Modern Web Guidance: dark-mode-toggle) ---------- */
function initThemeToggle() {
  const meta = document.querySelector('meta[name="color-scheme"]');
  const toggleBtn = document.getElementById("themeToggle");
  if (!meta || !toggleBtn) return;

  const darkMql = window.matchMedia("(prefers-color-scheme: dark)");

  const getSystemScheme = () => (darkMql.matches ? "dark" : "light");

  const getStoredScheme = () => {
    try {
      const v = localStorage.getItem("color-scheme");
      return v === "light" || v === "dark" ? v : null;
    } catch {
      return null;
    }
  };

  const applyMeta = (stored) => {
    meta.content = stored || "light dark";
  };

  toggleBtn.addEventListener("click", () => {
    const currentRendered = getStoredScheme() || getSystemScheme();
    const target = currentRendered === "dark" ? "light" : "dark";
    const system = getSystemScheme();
    try {
      if (target === system) {
        localStorage.removeItem("color-scheme");
        applyMeta(null);
      } else {
        localStorage.setItem("color-scheme", target);
        applyMeta(target);
      }
    } catch {
      applyMeta(target);
    }
  });

  window.addEventListener("storage", (e) => {
    if (e.key === "color-scheme") {
      applyMeta(e.newValue === "light" || e.newValue === "dark" ? e.newValue : null);
    }
  });

  // React to system theme changes when following system (no retroactive storage deletion)
  darkMql.addEventListener("change", () => {
    applyMeta(getStoredScheme());
  });
}

/* ---------- Light-Dismiss Fallback for <dialog closedby="any"> ---------- */
function setupDialogFallbacks() {
  const dialogs = document.querySelectorAll("dialog[closedby='any']");
  if (!("closedBy" in HTMLDialogElement.prototype)) {
    dialogs.forEach((dialog) => {
      dialog.addEventListener("click", (event) => {
        if (event.target !== dialog) return;
        const rect = dialog.getBoundingClientRect();
        const inside =
          rect.top <= event.clientY &&
          event.clientY <= rect.top + rect.height &&
          rect.left <= event.clientX &&
          event.clientX <= rect.left + rect.width;
        if (!inside) {
          dialog.close();
        }
      });
    });
  }

  document.querySelectorAll("[data-close-dialog]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const id = btn.getAttribute("data-close-dialog");
      document.getElementById(id)?.close();
    });
  });
}

/* ---------- Post-Interaction Validation & ARIA Sync (Modern Web Guidance) ---------- */
function initAccessibleValidation() {
  const linkError = (el, shown) => {
    const errorId = el.dataset.error;
    if (!errorId) return;
    const ids = (el.getAttribute("aria-describedby") || "")
      .split(/\s+/)
      .filter((id) => id && id !== errorId);
    if (shown) ids.push(errorId);
    if (ids.length) el.setAttribute("aria-describedby", ids.join(" "));
    else el.removeAttribute("aria-describedby");
  };

  const announcer = document.createElement("div");
  announcer.setAttribute("aria-live", "polite");
  announcer.classList.add("visually-hidden");
  document.body.append(announcer);

  let announceTimer;
  let announcedField;

  const spokenText = (node) => {
    const copy = node.cloneNode(true);
    copy.querySelectorAll('[aria-hidden="true"]').forEach((n) => n.remove());
    copy
      .querySelectorAll('[role="img"][aria-label]')
      .forEach((n) => n.replaceWith(`${n.getAttribute("aria-label")}: `));
    return copy.textContent.replace(/\s+/g, " ").trim();
  };

  const announceError = (el) => {
    const error = document.getElementById(el.dataset.error);
    if (!error) return;
    const label = el.labels?.[0] ? `${spokenText(el.labels[0])}: ` : "";
    clearTimeout(announceTimer);
    announcer.textContent = "";
    announcedField = el;
    announceTimer = setTimeout(() => {
      announcer.textContent = label + spokenText(error);
    }, 450);
  };

  const supportsUserInvalid = CSS.supports("selector(:user-invalid)");
  const dirtyState = new WeakMap();
  const flagged = new WeakSet();
  const announced = new WeakSet();

  const updateFallback = (el, announce = false) => {
    const isValid = el.validity.valid;
    el.classList.toggle("user-invalid-fallback", !isValid);
    el.classList.toggle("user-valid-fallback", isValid);
    el.setAttribute("aria-invalid", isValid ? "false" : "true");
    linkError(el, !isValid);
    if (!isValid && announce && !announced.has(el)) {
      announceError(el);
      announced.add(el);
    } else if (isValid) {
      announced.delete(el);
    }
  };

  const syncAria = (el, announce = false) => {
    if (!el.matches?.("input, select, textarea")) return;
    const invalid = supportsUserInvalid
      ? el.matches(":user-invalid")
      : el.classList.contains("user-invalid-fallback");
    if (invalid) {
      if (announce && !announced.has(el)) {
        announceError(el);
        announced.add(el);
      }
      el.setAttribute("aria-invalid", "true");
      linkError(el, true);
      flagged.add(el);
    } else if (flagged.has(el) || el.getAttribute("aria-invalid") !== "true") {
      el.setAttribute("aria-invalid", "false");
      linkError(el, false);
      flagged.delete(el);
      announced.delete(el);
      if (announcedField === el) {
        clearTimeout(announceTimer);
        announcer.textContent = "";
      }
    }
  };

  document.querySelectorAll("form input, form select, form textarea").forEach((el) => {
    el.setAttribute("aria-invalid", "false");
  });

  document.addEventListener(
    "blur",
    (e) => {
      const el = e.target;
      if (!el.matches?.("input, select, textarea")) return;
      if (!supportsUserInvalid) {
        const st = dirtyState.get(el) || { hasInteracted: false, hasBlurred: false };
        st.hasBlurred = true;
        dirtyState.set(el, st);
        if (st.hasInteracted) updateFallback(el, true);
      } else {
        syncAria(el, true);
      }
    },
    true
  );

  document.addEventListener("input", (e) => {
    const el = e.target;
    if (!el.matches?.("input, select, textarea")) return;
    if (!supportsUserInvalid) {
      const st = dirtyState.get(el) || { hasInteracted: false, hasBlurred: false };
      st.hasInteracted = true;
      dirtyState.set(el, st);
      if (st.hasBlurred) updateFallback(el, false);
    } else if (el.hasAttribute("aria-invalid")) {
      syncAria(el, false);
    }
  });

  document.addEventListener(
    "change",
    (e) => {
      const el = e.target;
      if (!el.matches?.("input, select, textarea")) return;
      if (!supportsUserInvalid) {
        const st = dirtyState.get(el) || { hasInteracted: false, hasBlurred: false };
        st.hasInteracted = true;
        dirtyState.set(el, st);
        if (st.hasBlurred) updateFallback(el, true);
      } else {
        syncAria(el, true);
      }
    },
    true
  );

  document.addEventListener(
    "invalid",
    (e) => {
      const el = e.target;
      if (!el.matches?.("input, select, textarea")) return;
      announced.add(el);
      if (!supportsUserInvalid) {
        dirtyState.set(el, { hasInteracted: true, hasBlurred: true });
        updateFallback(el, false);
      } else {
        syncAria(el, false);
      }
    },
    true
  );

  document.addEventListener(
    "reset",
    (e) => {
      const form = e.target;
      if (!form.elements) return;
      setTimeout(() => {
        [...form.elements].forEach((el) => {
          dirtyState.delete(el);
          el.classList?.remove("user-invalid-fallback", "user-valid-fallback");
          if (el.matches?.("input, select, textarea")) {
            el.setAttribute("aria-invalid", "false");
            linkError(el, false);
          }
          flagged.delete(el);
          announced.delete(el);
        });
      });
    },
    true
  );
}

/* ---------- Rendering ---------- */
function renderStats() {
  if (!state.stats) return;
  document.getElementById("statApps").textContent = String(state.stats.app_count);
  document.getElementById("statPrompts").textContent = String(state.stats.prompt_count);
  document.getElementById("statVotes").textContent = String(state.stats.vote_count);
  document.getElementById("statSavings").textContent = `$${state.stats.monthly_savings}/mo`;
}

function renderCategories() {
  const container = document.getElementById("categoryPills");
  const items = [{ name: "All", count: state.stats?.app_count || 0 }, ...state.categories];
  container.innerHTML = items
    .map(
      (cat) => `
      <button
        type="button"
        class="pill"
        data-category="${escapeHtml(cat.name)}"
        aria-pressed="${state.category === cat.name ? "true" : "false"}"
      >
        ${escapeHtml(cat.name)} (${cat.count})
      </button>`
    )
    .join("");
}

function renderDirectory() {
  const list = document.getElementById("appList");
  const countEl = document.getElementById("directoryCount");
  countEl.textContent = `${state.apps.length} ${state.apps.length === 1 ? "app" : "apps"}`;

  if (!state.apps.length) {
    list.innerHTML = `
      <div class="empty-state">
        <h3>No matching apps</h3>
        <p>Try another keyword or add this app to replace it with prompts.</p>
      </div>`;
    return;
  }

  list.innerHTML = state.apps
    .map((app) => {
      const selected = app.slug === state.selectedSlug;
      const canonTitle = app.canonical_prompt
        ? escapeHtml(app.canonical_prompt.title)
        : "No prompts yet";
      const costBadge =
        app.monthly_cost > 0
          ? `<span class="app-card-cost">Replaces $${app.monthly_cost}/mo</span>`
          : "";
      return `
        <article class="app-card ${selected ? "is-selected" : ""}" role="listitem" data-slug="${escapeHtml(app.slug)}">
          <header>
            <span class="app-monogram" aria-hidden="true">${escapeHtml(monogram(app.name))}</span>
            <div class="app-card-title-wrap">
              <h3>
                <a class="card-link" href="#app/${escapeHtml(app.slug)}" data-select-app="${escapeHtml(app.slug)}">
                  ${escapeHtml(app.name)}
                </a>
              </h3>
              <div class="app-card-sub">
                <span>${escapeHtml(app.category)}</span>
                ${costBadge}
              </div>
            </div>
          </header>
          <p class="app-card-canonical-preview">
            <strong>&#9733; Canonical:</strong> ${canonTitle}
          </p>
          <footer>
            <div class="meta-badges">
              <span class="badge">${app.prompt_count} ${app.prompt_count === 1 ? "prompt" : "prompts"}</span>
              <span class="badge">${app.total_score >= 0 ? "+" : ""}${app.total_score} net votes</span>
            </div>
            ${app.canonical_mode === "pinned" ? '<span class="badge badge-canon">Pinned</span>' : ""}
          </footer>
        </article>
      `;
    })
    .join("");
}

function renderPromptCard(prompt, app, { featured = false } = {}) {
  const isExpanded = featured || state.expandedPrompts.has(prompt.id);
  const needsCollapse = !featured && prompt.prompt_body.length > 360;
  const fillerOpen = state.openFillers.has(prompt.id);
  const varValues = state.varValues.get(prompt.id) || {};

  const canonBadge = prompt.is_canonical
    ? `<span class="badge badge-canon">&#9733; Canonical &middot; ${
        prompt.canonical_source === "pinned" ? "Pinned" : "Top Voted"
      }</span>`
    : "";

  const forkBadge = prompt.forked_from_title
    ? `<span class="badge badge-fork">Forked from ${escapeHtml(prompt.forked_from_title)}</span>`
    : "";

  const featuresHtml = prompt.replaces_features?.length
    ? `<div class="feature-chips" aria-label="Replaced app features">${prompt.replaces_features
        .map((f) => `<span class="feature-chip">${escapeHtml(f)}</span>`)
        .join("")}</div>`
    : "";

  const fillerHtml =
    prompt.variables?.length && fillerOpen
      ? `
      <div class="var-filler" data-filler-for="${prompt.id}">
        <div style="font-size:0.78rem;font-weight:700;">Fill placeholders live (updates Copy text):</div>
        <div class="var-filler-grid">
          ${prompt.variables
            .map(
              (v) => `
            <label>
              <span>{{${escapeHtml(v)}}}</span>
              <input
                type="text"
                data-var-prompt="${prompt.id}"
                data-var-name="${escapeHtml(v)}"
                value="${escapeHtml(varValues[v] || "")}"
                placeholder="Enter ${escapeHtml(v)}..."
              >
            </label>`
            )
            .join("")}
        </div>
      </div>`
      : "";

  const pinAction = prompt.is_canonical
    ? app.canonical_mode === "pinned"
      ? `<button type="button" class="btn btn-ghost" data-unpin-canonical="${escapeHtml(app.slug)}">Unpin (Auto by Votes)</button>`
      : ""
    : `<button type="button" class="btn btn-ghost" data-pin-canonical="${prompt.id}" data-app-slug="${escapeHtml(app.slug)}">Pin as Canonical</button>`;

  return `
    <article class="prompt-card ${prompt.is_canonical ? "is-canonical" : ""}" data-prompt-id="${prompt.id}">
      <div class="vote-rail" aria-label="Vote on prompt">
        <button
          type="button"
          class="vote-btn is-up"
          data-vote-prompt="${prompt.id}"
          data-vote-value="1"
          aria-pressed="${prompt.user_vote === 1 ? "true" : "false"}"
          aria-label="Upvote ${escapeHtml(prompt.title)}"
          title="Upvote"
        >
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
            <path d="m18 15-6-6-6 6"></path>
          </svg>
        </button>
        <span class="vote-score" title="${prompt.upvotes} upvotes, ${prompt.downvotes} downvotes">${prompt.score}</span>
        <button
          type="button"
          class="vote-btn is-down"
          data-vote-prompt="${prompt.id}"
          data-vote-value="-1"
          aria-pressed="${prompt.user_vote === -1 ? "true" : "false"}"
          aria-label="Downvote ${escapeHtml(prompt.title)}"
          title="Downvote"
        >
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
            <path d="m6 9 6 6 6-6"></path>
          </svg>
        </button>
        <span class="vote-breakdown">&uarr;${prompt.upvotes} &darr;${prompt.downvotes}</span>
      </div>

      <div class="prompt-main">
        <div class="prompt-top">
          <div class="prompt-title-line">
            <h4>${escapeHtml(prompt.title)}</h4>
            ${canonBadge}
            <span class="badge badge-accent">${escapeHtml(prompt.target_model)}</span>
            ${forkBadge}
          </div>
        </div>
        <p class="prompt-summary">${escapeHtml(prompt.summary)}</p>
        ${featuresHtml}
        ${fillerHtml}
        <pre class="prompt-box ${needsCollapse && !isExpanded ? "is-collapsed" : ""}" id="promptBody-${prompt.id}">${renderPromptBodyHtml(prompt)}</pre>

        <div class="prompt-footer">
          <div class="prompt-actions">
            <button type="button" class="btn btn-primary btn-sm" data-copy-prompt="${prompt.id}">
              Copy Prompt
            </button>
            ${
              prompt.variables?.length
                ? `<button type="button" class="btn btn-secondary btn-sm" data-toggle-filler="${prompt.id}" aria-expanded="${fillerOpen ? "true" : "false"}">
                    ${fillerOpen ? "Hide Variables" : `Fill ${prompt.variables.length} Vars`}
                  </button>`
                : ""
            }
            <button
              type="button"
              class="btn btn-canon"
              data-endorse-canonical="${prompt.id}"
              aria-pressed="${prompt.user_endorsed_canonical ? "true" : "false"}"
              title="Cast your 1 canonical endorsement for this app"
            >
              &#9733; ${prompt.user_endorsed_canonical ? "Endorsed Canonical" : "Vote Canonical"} (${prompt.canonical_votes})
            </button>
            <button type="button" class="btn btn-secondary btn-sm" data-fork-prompt="${prompt.id}">
              Fork
            </button>
            ${
              needsCollapse
                ? `<button type="button" class="btn btn-ghost" data-toggle-expand="${prompt.id}">
                    ${isExpanded ? "Collapse" : "Expand Full"}
                  </button>`
                : ""
            }
            ${pinAction}
          </div>

          <div class="prompt-byline">
            <span>by <strong>@${escapeHtml(prompt.author)}</strong></span>
            <span>&middot;</span>
            <span>${prompt.copy_count} copies</span>
          </div>
        </div>
      </div>
    </article>
  `;
}

function renderWorkspace() {
  const container = document.getElementById("workspaceContent");
  const app = state.selectedApp;
  if (!app) {
    container.innerHTML = `
      <div class="empty-state">
        <h3>Select an app to explore its prompts</h3>
        <p>Pick any app on the left or add a new app to replace with prompts.</p>
      </div>`;
    return;
  }

  const modeLabel =
    app.canonical_mode === "pinned"
      ? `Canonical Mode: Pinned`
      : `Canonical Mode: Auto (Highest Net Votes)`;

  const canonicalHtml = app.canonical_prompt
    ? `
      <section aria-labelledby="canonHeading">
        <div class="section-label-row">
          <h3 id="canonHeading">&#9733; Canonical Prompt for ${escapeHtml(app.name)}</h3>
          <span class="badge badge-canon">${modeLabel}</span>
        </div>
        ${renderPromptCard(app.canonical_prompt, app, { featured: true })}
      </section>`
    : `
      <div class="empty-state">
        <h3>No prompts for ${escapeHtml(app.name)} yet</h3>
        <p>Write the first prompt to automatically crown it as the canonical replacement.</p>
        <button type="button" class="btn btn-primary" data-write-for-app="${escapeHtml(app.slug)}">
          + Write First Prompt
        </button>
      </div>`;

  const altCount = app.alternatives.length;
  const alternativesHtml = `
    <section aria-labelledby="altsHeading">
      <div class="section-label-row">
        <h3 id="altsHeading">Competing &amp; Alternative Prompts (${altCount})</h3>
        <div class="prompt-tabs" role="group" aria-label="Sort competing prompts">
          <button type="button" class="prompt-tab" data-prompt-sort="top" aria-pressed="${state.promptSort === "top"}">Top Voted</button>
          <button type="button" class="prompt-tab" data-prompt-sort="canonical" aria-pressed="${state.promptSort === "canonical"}">Canonical Picks</button>
          <button type="button" class="prompt-tab" data-prompt-sort="newest" aria-pressed="${state.promptSort === "newest"}">Newest</button>
        </div>
      </div>
      ${
        altCount
          ? app.alternatives.map((p) => renderPromptCard(p, app, { featured: false })).join("")
          : `<div class="empty-state">
              <p>No competing prompts yet. Fork the canonical prompt or write a specialized alternative for ${escapeHtml(app.name)}.</p>
            </div>`
      }
    </section>`;

  container.innerHTML = `
    <div class="workspace-header">
      <div class="workspace-title-block">
        <span class="app-monogram app-monogram-lg" aria-hidden="true">${escapeHtml(monogram(app.name))}</span>
        <div>
          <h2>
            ${escapeHtml(app.name)}
            <span class="badge">${escapeHtml(app.category)}</span>
            ${app.monthly_cost > 0 ? `<span class="badge" style="color:var(--up)">Replaces ~$${app.monthly_cost}/mo</span>` : ""}
          </h2>
          <p class="workspace-tagline">${escapeHtml(app.tagline)}</p>
          <div class="workspace-meta-row">
            <span class="badge">${app.prompt_count} ${app.prompt_count === 1 ? "prompt" : "prompts"}</span>
            <span class="badge">${app.total_score >= 0 ? "+" : ""}${app.total_score} combined net votes</span>
            ${
              app.website_domain
                ? `<span class="badge">Target: ${escapeHtml(app.website_domain)}</span>`
                : ""
            }
          </div>
        </div>
      </div>

      <div class="workspace-actions">
        ${
          app.canonical_mode === "pinned"
            ? `<button type="button" class="btn btn-secondary btn-sm" data-unpin-canonical="${escapeHtml(app.slug)}">Switch to Auto Canonical</button>`
            : ""
        }
        <button type="button" class="btn btn-primary" data-write-for-app="${escapeHtml(app.slug)}">
          + Write Prompt for ${escapeHtml(app.name)}
        </button>
      </div>
    </div>
    ${canonicalHtml}
    ${alternativesHtml}
  `;
}

function populateModalSelects() {
  const appSelect = document.getElementById("promptAppSelect");
  appSelect.innerHTML = state.apps
    .map(
      (a) =>
        `<option value="${escapeHtml(a.slug)}" ${a.slug === state.selectedSlug ? "selected" : ""}>${escapeHtml(a.name)}</option>`
    )
    .join("");

  const modelSelect = document.getElementById("promptModelSelect");
  if (state.modelsAll.length && !modelSelect.options.length) {
    modelSelect.innerHTML = state.modelsAll
      .map((m) => `<option value="${escapeHtml(m)}">${escapeHtml(m)}</option>`)
      .join("");
  }

  const catSelect = document.getElementById("appCategorySelect");
  if (state.categoriesAll.length && !catSelect.options.length) {
    catSelect.innerHTML = state.categoriesAll
      .map((c) => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`)
      .join("");
  }
}

/* ---------- Data Loading ---------- */
async function loadApps({ preserveSelection = true } = {}) {
  const params = new URLSearchParams();
  if (state.query.trim()) params.set("q", state.query.trim());
  if (state.category && state.category !== "All") params.set("category", state.category);
  if (state.appSort) params.set("sort", state.appSort);

  const data = await apiFetch(`./api/apps?${params.toString()}`);
  state.apps = data.apps || [];
  state.categories = data.categories || [];
  state.stats = data.stats || null;
  if (data.categories_all) state.categoriesAll = data.categories_all;
  if (data.models_all) state.modelsAll = data.models_all;

  renderStats();
  renderCategories();
  populateModalSelects();

  const hashSlug = parseHashSlug();
  let targetSlug = null;
  if (hashSlug && state.apps.some((a) => a.slug === hashSlug)) {
    targetSlug = hashSlug;
  } else if (preserveSelection && state.selectedSlug && state.apps.some((a) => a.slug === state.selectedSlug)) {
    targetSlug = state.selectedSlug;
  } else if (state.apps.length) {
    targetSlug = state.apps[0].slug;
  }

  state.selectedSlug = targetSlug;
  renderDirectory();

  if (targetSlug) {
    await loadAppDetail(targetSlug);
  } else {
    state.selectedApp = null;
    renderWorkspace();
  }
}

async function loadAppDetail(slug) {
  const params = new URLSearchParams({ sort: state.promptSort });
  const appData = await apiFetch(`./api/apps/${encodeURIComponent(slug)}?${params.toString()}`);
  state.selectedSlug = appData.slug;
  state.selectedApp = appData;
  if (window.location.hash !== `#app/${appData.slug}`) {
    history.replaceState(null, "", `#app/${appData.slug}`);
  }
  renderDirectory();
  renderWorkspace();
}

function parseHashSlug() {
  const m = window.location.hash.match(/^#app\/([a-z0-9-]+)$/);
  return m ? m[1] : null;
}

/* ---------- Modal Launchers ---------- */
function openWritePromptModal({ appSlug = null, forkPrompt = null } = {}) {
  const dialog = document.getElementById("promptDialog");
  const form = document.getElementById("promptForm");
  const serverErr = document.getElementById("promptFormServerError");
  const forkBanner = document.getElementById("forkBanner");
  const forkInput = document.getElementById("promptForkedFrom");
  const titleHeading = document.getElementById("promptDialogTitle");

  form.reset();
  serverErr.hidden = true;
  serverErr.textContent = "";
  populateModalSelects();

  const targetSlug = appSlug || state.selectedSlug || state.apps[0]?.slug || "";
  if (targetSlug) {
    document.getElementById("promptAppSelect").value = targetSlug;
  }

  if (forkPrompt) {
    titleHeading.textContent = "Fork & Improve Prompt";
    forkInput.value = String(forkPrompt.id);
    document.getElementById("forkSourceLabel").textContent = forkPrompt.title;
    forkBanner.hidden = false;
    document.getElementById("promptTitleInput").value = `${forkPrompt.title} (v2)`;
    document.getElementById("promptSummaryInput").value = forkPrompt.summary;
    document.getElementById("promptBodyInput").value = forkPrompt.prompt_body;
    document.getElementById("promptModelSelect").value = forkPrompt.target_model || "Any LLM";
    document.getElementById("promptFeaturesInput").value = (forkPrompt.replaces_features || []).join(", ");
  } else {
    titleHeading.textContent = "Write a Replacement Prompt";
    forkInput.value = "";
    forkBanner.hidden = true;
  }

  dialog.showModal();
  document.getElementById("promptTitleInput").focus();
}

function openAddAppModal() {
  const dialog = document.getElementById("appDialog");
  const form = document.getElementById("appForm");
  const serverErr = document.getElementById("appFormServerError");
  form.reset();
  serverErr.hidden = true;
  serverErr.textContent = "";
  populateModalSelects();
  dialog.showModal();
  document.getElementById("appNameInput").focus();
}

/* ---------- Actions ---------- */
async function handleVote(promptId, value) {
  try {
    const res = await apiFetch(`./api/prompts/${promptId}/vote`, {
      method: "POST",
      body: JSON.stringify({ value }),
    });
    state.selectedApp = res.app;
    renderWorkspace();
    await refreshDirectorySummary();
    if (res.canonical_changed && res.app.canonical_prompt) {
      showToast(`New Canonical Prompt for ${res.app.name}: "${res.app.canonical_prompt.title}"`);
    }
  } catch (err) {
    showToast(err.message);
  }
}

async function handleEndorseCanonical(promptId) {
  try {
    const res = await apiFetch(`./api/prompts/${promptId}/endorse-canonical`, {
      method: "POST",
      body: JSON.stringify({}),
    });
    state.selectedApp = res.app;
    renderWorkspace();
    await refreshDirectorySummary();
    if (res.canonical_changed && res.app.canonical_prompt) {
      showToast(`Canonical updated to "${res.app.canonical_prompt.title}"!`);
    } else if (res.prompt.user_endorsed_canonical) {
      showToast(`Endorsed "${res.prompt.title}" as your canonical pick.`);
    } else {
      showToast("Removed canonical endorsement.");
    }
  } catch (err) {
    showToast(err.message);
  }
}

async function handlePinCanonical(appSlug, promptId) {
  try {
    const updatedApp = await apiFetch(`./api/apps/${encodeURIComponent(appSlug)}/canonical`, {
      method: "POST",
      body: JSON.stringify({ prompt_id: promptId }),
    });
    state.selectedApp = updatedApp;
    renderWorkspace();
    await refreshDirectorySummary();
    if (promptId === null) {
      showToast(`${updatedApp.name} reverted to Auto Canonical (highest net votes).`);
    } else if (updatedApp.canonical_prompt) {
      showToast(`Pinned "${updatedApp.canonical_prompt.title}" as Canonical for ${updatedApp.name}.`);
    }
  } catch (err) {
    showToast(err.message);
  }
}

async function handleCopyPrompt(promptId) {
  const prompt = state.selectedApp?.prompts?.find((p) => p.id === promptId);
  if (!prompt) return;
  const text = getFilledPromptText(prompt);
  try {
    await navigator.clipboard.writeText(text);
    showToast(`Copied "${prompt.title}" to clipboard.`);
  } catch {
    // Fallback for restricted clipboard contexts
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.append(ta);
    ta.select();
    document.execCommand("copy");
    ta.remove();
    showToast(`Copied "${prompt.title}" to clipboard.`);
  }
  try {
    const res = await apiFetch(`./api/prompts/${promptId}/copy`, { method: "POST", body: "{}" });
    prompt.copy_count = res.copy_count;
    renderWorkspace();
  } catch {
    // Non-critical
  }
}

async function refreshDirectorySummary() {
  const params = new URLSearchParams();
  if (state.query.trim()) params.set("q", state.query.trim());
  if (state.category && state.category !== "All") params.set("category", state.category);
  if (state.appSort) params.set("sort", state.appSort);
  const data = await apiFetch(`./api/apps?${params.toString()}`);
  state.apps = data.apps || [];
  state.categories = data.categories || [];
  state.stats = data.stats || null;
  renderStats();
  renderCategories();
  renderDirectory();
  populateModalSelects();
}

/* ---------- Event Wiring ---------- */
function bindEvents() {
  let searchTimer = null;
  document.getElementById("searchInput").addEventListener("input", (e) => {
    state.query = e.target.value;
    clearTimeout(searchTimer);
    searchTimer = setTimeout(() => {
      loadApps({ preserveSelection: true });
    }, 180);
  });

  document.getElementById("appSortSelect").addEventListener("change", (e) => {
    state.appSort = e.target.value;
    loadApps({ preserveSelection: true });
  });

  document.getElementById("categoryPills").addEventListener("click", (e) => {
    const btn = e.target.closest("[data-category]");
    if (!btn) return;
    state.category = btn.getAttribute("data-category");
    loadApps({ preserveSelection: true });
  });

  document.getElementById("appList").addEventListener("click", (e) => {
    const link = e.target.closest("[data-select-app]");
    if (!link) return;
    e.preventDefault();
    const slug = link.getAttribute("data-select-app");
    if (slug) {
      loadAppDetail(slug);
    }
  });

  document.getElementById("workspaceContent").addEventListener("click", (e) => {
    const voteBtn = e.target.closest("[data-vote-prompt]");
    if (voteBtn) {
      handleVote(
        Number(voteBtn.getAttribute("data-vote-prompt")),
        Number(voteBtn.getAttribute("data-vote-value"))
      );
      return;
    }

    const endorseBtn = e.target.closest("[data-endorse-canonical]");
    if (endorseBtn) {
      handleEndorseCanonical(Number(endorseBtn.getAttribute("data-endorse-canonical")));
      return;
    }

    const pinBtn = e.target.closest("[data-pin-canonical]");
    if (pinBtn) {
      handlePinCanonical(
        pinBtn.getAttribute("data-app-slug"),
        Number(pinBtn.getAttribute("data-pin-canonical"))
      );
      return;
    }

    const unpinBtn = e.target.closest("[data-unpin-canonical]");
    if (unpinBtn) {
      handlePinCanonical(unpinBtn.getAttribute("data-unpin-canonical"), null);
      return;
    }

    const copyBtn = e.target.closest("[data-copy-prompt]");
    if (copyBtn) {
      handleCopyPrompt(Number(copyBtn.getAttribute("data-copy-prompt")));
      return;
    }

    const forkBtn = e.target.closest("[data-fork-prompt]");
    if (forkBtn) {
      const pid = Number(forkBtn.getAttribute("data-fork-prompt"));
      const target = state.selectedApp?.prompts?.find((p) => p.id === pid);
      if (target) {
        openWritePromptModal({ appSlug: state.selectedApp.slug, forkPrompt: target });
      }
      return;
    }

    const fillerBtn = e.target.closest("[data-toggle-filler]");
    if (fillerBtn) {
      const pid = Number(fillerBtn.getAttribute("data-toggle-filler"));
      if (state.openFillers.has(pid)) state.openFillers.delete(pid);
      else state.openFillers.add(pid);
      renderWorkspace();
      return;
    }

    const expandBtn = e.target.closest("[data-toggle-expand]");
    if (expandBtn) {
      const pid = Number(expandBtn.getAttribute("data-toggle-expand"));
      if (state.expandedPrompts.has(pid)) state.expandedPrompts.delete(pid);
      else state.expandedPrompts.add(pid);
      renderWorkspace();
      return;
    }

    const sortTab = e.target.closest("[data-prompt-sort]");
    if (sortTab) {
      state.promptSort = sortTab.getAttribute("data-prompt-sort");
      if (state.selectedSlug) loadAppDetail(state.selectedSlug);
      return;
    }

    const writeBtn = e.target.closest("[data-write-for-app]");
    if (writeBtn) {
      openWritePromptModal({ appSlug: writeBtn.getAttribute("data-write-for-app") });
    }
  });

  document.getElementById("workspaceContent").addEventListener("input", (e) => {
    const varInput = e.target.closest("[data-var-prompt]");
    if (!varInput) return;
    const pid = Number(varInput.getAttribute("data-var-prompt"));
    const varName = varInput.getAttribute("data-var-name");
    const map = state.varValues.get(pid) || {};
    map[varName] = varInput.value;
    state.varValues.set(pid, map);

    const prompt = state.selectedApp?.prompts?.find((p) => p.id === pid);
    const bodyEl = document.getElementById(`promptBody-${pid}`);
    if (prompt && bodyEl) {
      bodyEl.innerHTML = renderPromptBodyHtml(prompt);
    }
  });

  document.getElementById("openWritePromptBtn").addEventListener("click", () => {
    openWritePromptModal({ appSlug: state.selectedSlug });
  });

  document.getElementById("openAddAppBtn").addEventListener("click", () => {
    openAddAppModal();
  });

  document.getElementById("clearForkBtn").addEventListener("click", () => {
    document.getElementById("promptForkedFrom").value = "";
    document.getElementById("forkBanner").hidden = true;
  });

  document.getElementById("promptForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const form = e.currentTarget;
    const serverErr = document.getElementById("promptFormServerError");
    serverErr.hidden = true;

    if (!form.checkValidity()) {
      const firstInvalid = form.querySelector(":invalid");
      firstInvalid?.focus();
      return;
    }

    const fd = new FormData(form);
    const slug = String(fd.get("app_slug") || "");
    const payload = {
      title: String(fd.get("title") || ""),
      summary: String(fd.get("summary") || ""),
      prompt_body: String(fd.get("prompt_body") || ""),
      target_model: String(fd.get("target_model") || "Any LLM"),
      replaces_features: String(fd.get("replaces_features") || ""),
      author: String(fd.get("author") || "community"),
      forked_from_id: fd.get("forked_from_id") ? Number(fd.get("forked_from_id")) : null,
    };

    const submitBtn = document.getElementById("submitPromptBtn");
    submitBtn.disabled = true;
    try {
      const res = await apiFetch(`./api/apps/${encodeURIComponent(slug)}/prompts`, {
        method: "POST",
        body: JSON.stringify(payload),
      });
      document.getElementById("promptDialog").close();
      state.selectedSlug = res.app.slug;
      state.selectedApp = res.app;
      await refreshDirectorySummary();
      renderWorkspace();
      showToast(`Published "${res.prompt.title}" for ${res.app.name}!`);
    } catch (err) {
      serverErr.textContent = err.message;
      serverErr.hidden = false;
    } finally {
      submitBtn.disabled = false;
    }
  });

  document.getElementById("appForm").addEventListener("submit", async (e) => {
    e.preventDefault();
    const form = e.currentTarget;
    const serverErr = document.getElementById("appFormServerError");
    serverErr.hidden = true;

    if (!form.checkValidity()) {
      const firstInvalid = form.querySelector(":invalid");
      firstInvalid?.focus();
      return;
    }

    const fd = new FormData(form);
    const firstBody = String(fd.get("first_prompt_body") || "").trim();
    const firstTitle = String(fd.get("first_prompt_title") || "").trim();

    const payload = {
      name: String(fd.get("name") || ""),
      category: String(fd.get("category") || "Productivity"),
      tagline: String(fd.get("tagline") || ""),
      monthly_cost: Number(fd.get("monthly_cost") || 0),
      website_domain: String(fd.get("website_domain") || ""),
      initial_prompt: firstBody
        ? {
            title: firstTitle || `${fd.get("name")} Canonical Replacement`,
            summary: String(fd.get("tagline") || ""),
            prompt_body: firstBody,
          }
        : null,
    };

    const submitBtn = document.getElementById("submitAppBtn");
    submitBtn.disabled = true;
    try {
      const createdApp = await apiFetch("./api/apps", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      document.getElementById("appDialog").close();
      state.category = "All";
      state.query = "";
      document.getElementById("searchInput").value = "";
      state.selectedSlug = createdApp.slug;
      state.selectedApp = createdApp;
      await loadApps({ preserveSelection: true });
      showToast(`Added ${createdApp.name} to PromptSwap!`);
    } catch (err) {
      serverErr.textContent = err.message;
      serverErr.hidden = false;
    } finally {
      submitBtn.disabled = false;
    }
  });

  window.addEventListener("hashchange", () => {
    const slug = parseHashSlug();
    if (slug && slug !== state.selectedSlug) {
      loadAppDetail(slug).catch(() => {});
    }
  });
}

/* ---------- Bootstrap ---------- */
initThemeToggle();
setupDialogFallbacks();
initAccessibleValidation();
bindEvents();
loadApps({ preserveSelection: true }).catch((err) => {
  document.getElementById("workspaceContent").innerHTML = `
    <div class="empty-state">
      <h3>Could not load PromptSwap</h3>
      <p>${escapeHtml(err.message)}</p>
    </div>`;
});
