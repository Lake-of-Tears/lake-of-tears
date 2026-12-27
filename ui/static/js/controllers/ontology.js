/**
 * Lake of Tears - Native Semantic & Ontology Studio Controller (#627)
 * Powers:
 * 1. Catalog-level Ontology & Certification Drawer (Glossary Terms, Relationships / Join Graph, Certified Metrics, Profiler, Auto-Compiler, Ossie YAML / TOON Import-Export)
 * 2. Table-level Semantics & Column Profile Tab inside the Table Details Drawer
 */

(function () {
  'use strict';

  const state = {
    catalogSlug: '',
    catalogName: '',
    accessLevel: 'read', // 'read' | 'write' | 'owner'
    activeSubTab: 'terms', // 'terms' | 'relationships' | 'metrics'
    searchQuery: '',
    data: null,
    compilePollTimer: null,
    activeJob: null,
  };

  function esc(str) {
    return String(str ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function toast(msg, type = 'info') {
    if (typeof window.showCatalogToast === 'function') {
      window.showCatalogToast(msg, type);
    } else {
      console.log(`[ontology:${type}] ${msg}`);
    }
  }

  function statusBadge(status) {
    const s = (status || 'draft').toLowerCase();
    if (s === 'certified') {
      return '<span class="text-[10px] px-1.5 py-0.5 rounded-full bg-emerald-500/15 text-emerald-400 border border-emerald-500/30 font-semibold uppercase tracking-wide">Certified</span>';
    }
    if (s === 'stale') {
      return '<span class="text-[10px] px-1.5 py-0.5 rounded-full bg-amber-500/15 text-amber-400 border border-amber-500/30 font-semibold uppercase tracking-wide">Stale</span>';
    }
    return '<span class="text-[10px] px-1.5 py-0.5 rounded-full bg-gray-500/15 text-gray-400 border border-gray-500/30 font-semibold uppercase tracking-wide">Draft</span>';
  }

  function canWrite() {
    return state.accessLevel === 'write' || state.accessLevel === 'owner';
  }

  function isOwner() {
    return state.accessLevel === 'owner';
  }

  async function apiFetch(path, opts = {}) {
    const resp = await fetch(`/api/catalogs/${encodeURIComponent(state.catalogSlug)}/ontology${path}`, {
      credentials: 'include',
      ...opts,
    });
    const ct = resp.headers.get('content-type') || '';
    const body = ct.includes('application/json') ? await resp.json() : await resp.text();
    if (!resp.ok) {
      const detail = typeof body === 'object' && body ? (body.detail || body.error || JSON.stringify(body)) : String(body);
      throw new Error(detail || `HTTP ${resp.status}`);
    }
    return body;
  }

  window.openCatalogOntology = async function (catalogSlug, catalogName, accessLevel) {
    if (typeof window.closePanel === 'function') window.closePanel();
    state.catalogSlug = catalogSlug;
    state.catalogName = catalogName || catalogSlug;
    state.accessLevel = (accessLevel || 'read').toLowerCase();
    state.searchQuery = '';

    const drawer = document.getElementById('ontology-drawer');
    const overlay = document.getElementById('ontology-overlay');
    const titleEl = document.getElementById('ontology-drawer-title');
    if (titleEl) titleEl.textContent = `${state.catalogName} — Semantic Ontology`;
    if (drawer) {
      drawer.classList.remove('hidden');
      drawer.style.display = 'flex';
    }
    if (overlay) overlay.classList.remove('hidden');

    await refreshOntology();
  };

  window.closeCatalogOntology = function () {
    if (state.compilePollTimer) {
      clearInterval(state.compilePollTimer);
      state.compilePollTimer = null;
    }
    const drawer = document.getElementById('ontology-drawer');
    const overlay = document.getElementById('ontology-overlay');
    if (drawer) {
      drawer.classList.add('hidden');
      drawer.style.display = 'none';
    }
    if (overlay) overlay.classList.add('hidden');
  };

  window.switchOntologySubTab = function (tab) {
    state.activeSubTab = tab;
    ['terms', 'relationships', 'metrics'].forEach((t) => {
      const btn = document.getElementById(`ont-tab-${t}`);
      if (!btn) return;
      if (t === tab) {
        btn.className = 'px-3 py-1.5 text-xs font-semibold border-b-2 border-indigo-500 text-indigo-400 transition-colors';
      } else {
        btn.className = 'px-3 py-1.5 text-xs font-semibold border-b-2 border-transparent text-gray-400 hover:text-gray-200 transition-colors';
      }
    });
    renderBody();
  };

  window.filterOntologyTerms = function (q) {
    state.searchQuery = (q || '').trim().toLowerCase();
    renderBody();
  };

  async function refreshOntology() {
    const bodyEl = document.getElementById('ontology-drawer-body');
    if (bodyEl) {
      bodyEl.innerHTML = '<div class="py-12 text-center text-xs text-gray-500">Loading catalog ontology...</div>';
    }
    try {
      const data = await apiFetch('?format=json');
      state.data = data;
      if (data.access_level) state.accessLevel = data.access_level;
      renderControls();
      renderBody();
    } catch (err) {
      if (bodyEl) {
        bodyEl.innerHTML = `<div class="p-4 rounded-lg bg-red-500/10 border border-red-500/30 text-xs text-red-400">Failed to load ontology: ${esc(err.message)}</div>`;
      }
    }
  }

  function renderControls() {
    const bar = document.getElementById('ontology-controls-bar');
    if (!bar || !state.data) return;
    const s = state.data.settings || {};
    const rolePill = `<span class="text-[10px] px-2 py-0.5 rounded-full border border-indigo-500/30 bg-indigo-500/10 text-indigo-300 font-mono uppercase">${esc(state.accessLevel)}</span>`;

    const ownerToggles = isOwner()
      ? `
        <label class="inline-flex items-center gap-1.5 text-[11px] text-gray-300 cursor-pointer">
          <input type="checkbox" ${s.profiling_enabled ? 'checked' : ''} onchange="toggleOntologySetting('profiling_enabled', this.checked)" class="rounded border-gray-600 bg-gray-900 text-indigo-500">
          <span>Scheduled Profiling</span>
        </label>
        <label class="inline-flex items-center gap-1.5 text-[11px] text-gray-300 cursor-pointer">
          <input type="checkbox" ${s.auto_compile_enabled ? 'checked' : ''} onchange="toggleOntologySetting('auto_compile_enabled', this.checked)" class="rounded border-gray-600 bg-gray-900 text-indigo-500">
          <span>Opt-In Auto-Compile</span>
        </label>
      `
      : '';

    const writeBtns = canWrite()
      ? `<button type="button" onclick="triggerOntologyProfile()" class="px-2.5 py-1 rounded text-xs font-medium bg-cyan-600/20 hover:bg-cyan-600/30 text-cyan-300 border border-cyan-500/30 transition-colors">Run Profiler</button>`
      : '';

    const ownerBtns = isOwner()
      ? `
        <button type="button" onclick="triggerOntologyCompile()" class="px-2.5 py-1 rounded text-xs font-medium bg-indigo-600/25 hover:bg-indigo-600/40 text-indigo-300 border border-indigo-500/40 transition-colors">Auto-Compile Drafts</button>
        <button type="button" onclick="openOntologyImportModal()" class="px-2.5 py-1 rounded text-xs font-medium bg-white/[0.05] hover:bg-white/[0.1] text-gray-200 border border-white/[0.1] transition-colors">Import Ossie YAML</button>
      `
      : '';

    const jobBanner = state.activeJob
      ? `<div class="w-full mt-2 px-3 py-1.5 rounded bg-indigo-950/50 border border-indigo-500/30 text-[11px] text-indigo-200 flex items-center justify-between">
          <span>Auto-Compile (${esc(state.activeJob.status)}): ${state.activeJob.tables_done || 0}/${state.activeJob.tables_total || 0} tables &bull; ${state.activeJob.terms_drafted || 0} terms &bull; ${state.activeJob.relationships_verified || 0} verified joins (${state.activeJob.relationships_rejected || 0} rejected)</span>
          ${state.activeJob.error ? `<span class="text-red-400">${esc(state.activeJob.error)}</span>` : ''}
        </div>`
      : '';

    bar.innerHTML = `
      <div class="flex flex-wrap items-center justify-between gap-2 w-full">
        <div class="flex flex-wrap items-center gap-3">
          ${rolePill}
          ${ownerToggles}
        </div>
        <div class="flex flex-wrap items-center gap-1.5">
          ${writeBtns}
          ${ownerBtns}
          <a href="/api/catalogs/${encodeURIComponent(state.catalogSlug)}/ontology/export?format=ossie" target="_blank" class="px-2 py-1 rounded text-[11px] font-mono bg-white/[0.04] hover:bg-white/[0.08] text-gray-300 border border-white/[0.08]">Export Ossie</a>
          <a href="/api/catalogs/${encodeURIComponent(state.catalogSlug)}/ontology/export?format=toon" target="_blank" class="px-2 py-1 rounded text-[11px] font-mono bg-white/[0.04] hover:bg-white/[0.08] text-gray-300 border border-white/[0.08]">TOON</a>
          <a href="/api/catalogs/${encodeURIComponent(state.catalogSlug)}/ontology/export?format=json" target="_blank" class="px-2 py-1 rounded text-[11px] font-mono bg-white/[0.04] hover:bg-white/[0.08] text-gray-300 border border-white/[0.08]">JSON</a>
        </div>
      </div>
      ${jobBanner}
    `;
  }

  function renderBody() {
    const bodyEl = document.getElementById('ontology-drawer-body');
    if (!bodyEl || !state.data) return;

    const terms = state.data.terms || [];
    const rels = state.data.relationships || [];
    const metrics = state.data.metrics || [];

    const tCount = document.getElementById('ont-count-terms');
    const rCount = document.getElementById('ont-count-relationships');
    const mCount = document.getElementById('ont-count-metrics');
    if (tCount) tCount.textContent = terms.length;
    if (rCount) rCount.textContent = rels.length;
    if (mCount) mCount.textContent = metrics.length;

    if (state.activeSubTab === 'terms') {
      renderTermsView(bodyEl, terms);
    } else if (state.activeSubTab === 'relationships') {
      renderRelationshipsView(bodyEl, rels);
    } else {
      renderMetricsView(bodyEl, metrics);
    }
  }

  function renderTermsView(container, terms) {
    const q = state.searchQuery;
    const filtered = terms.filter((t) => {
      if (!q) return true;
      const hay = `${t.name} ${t.slug} ${t.description || ''} ${(t.synonyms || []).join(' ')}`.toLowerCase();
      return hay.includes(q);
    });

    const addForm = canWrite()
      ? `
        <form onsubmit="submitNewOntologyTerm(event)" class="p-3 rounded-lg border border-white/[0.08] bg-white/[0.02] space-y-2 mb-4">
          <div class="text-xs font-semibold text-gray-300">Add Glossary Term</div>
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
            <input id="ont-new-term-name" type="text" required placeholder="Term name (e.g. Prime Cost)" class="input-dark text-xs px-2.5 py-1.5 rounded">
            <input id="ont-new-term-synonyms" type="text" placeholder="Synonyms (comma-separated)" class="input-dark text-xs px-2.5 py-1.5 rounded">
          </div>
          <div class="flex gap-2">
            <input id="ont-new-term-desc" type="text" placeholder="Business definition..." class="input-dark text-xs px-2.5 py-1.5 rounded flex-1">
            <button type="submit" class="px-3 py-1.5 rounded text-xs font-medium bg-indigo-600 hover:bg-indigo-500 text-white">Add</button>
          </div>
        </form>
      `
      : '';

    const cards = filtered.length
      ? filtered
          .map((t) => {
            const syns = (t.synonyms || [])
              .map((s) => `<span class="text-[10px] px-1.5 py-0.5 rounded bg-white/[0.05] text-gray-300 font-mono">${esc(s)}</span>`)
              .join(' ');
            const maps = (t.mappings || [])
              .map((m) => `<span class="text-[10px] px-1.5 py-0.5 rounded bg-blue-500/10 text-blue-300 font-mono">${esc(m.schema_slug ? `${m.schema_slug}.${m.table_slug}` : m.table_slug || '')}${m.column_name ? `.${esc(m.column_name)}` : ''}</span>`)
              .join(' ');
            const certBtn = isOwner()
              ? `<button type="button" onclick="toggleOntologyCertify('term', '${t.id}', ${t.certification_status !== 'certified'})" class="px-2 py-0.5 rounded text-[11px] border ${t.certification_status === 'certified' ? 'border-amber-500/40 text-amber-300 hover:bg-amber-500/10' : 'border-emerald-500/40 text-emerald-300 hover:bg-emerald-500/10'}">${t.certification_status === 'certified' ? 'Uncertify' : 'Certify'}</button>`
              : '';
            const delBtn =
              (isOwner() || (canWrite() && t.certification_status !== 'certified'))
                ? `<button type="button" onclick="deleteOntologyItem('terms', '${t.id}')" class="px-2 py-0.5 rounded text-[11px] text-gray-500 hover:text-red-400">Delete</button>`
                : '';

            return `
              <div class="p-3.5 rounded-lg border border-white/[0.07] bg-white/[0.02] space-y-1.5">
                <div class="flex items-center justify-between gap-2">
                  <div class="flex items-center gap-2 flex-wrap">
                    <span class="text-sm font-semibold text-gray-100">${esc(t.name)}</span>
                    ${statusBadge(t.certification_status)}
                    <span class="text-[10px] font-mono text-gray-500">${esc(t.managed_by)}</span>
                  </div>
                  <div class="flex items-center gap-1.5">${certBtn}${delBtn}</div>
                </div>
                <p class="text-xs text-gray-400">${esc(t.description || 'No description')}</p>
                ${syns ? `<div class="flex flex-wrap gap-1 pt-1"><span class="text-[10px] text-gray-500 mr-1">Synonyms:</span>${syns}</div>` : ''}
                ${maps ? `<div class="flex flex-wrap gap-1 pt-0.5"><span class="text-[10px] text-gray-500 mr-1">Mapped:</span>${maps}</div>` : ''}
              </div>
            `;
          })
          .join('')
      : '<div class="py-10 text-center text-xs text-gray-500">No glossary terms defined yet. Add terms manually, import Ossie YAML, or run Auto-Compile.</div>';

    container.innerHTML = `
      <div class="mb-3">
        <input type="search" value="${esc(state.searchQuery)}" oninput="filterOntologyTerms(this.value)" placeholder="Search glossary terms & synonyms..." class="input-dark text-xs px-3 py-1.5 rounded w-full">
      </div>
      ${addForm}
      <div class="space-y-2.5">${cards}</div>
    `;
  }

  function renderRelationshipsView(container, rels) {
    const tables = (state.data.tables || []).map((t) => `${t.schema_slug}.${t.table_slug}`);
    const optsHtml = tables.map((fq) => `<option value="${esc(fq)}">${esc(fq)}</option>`).join('');

    const addForm = canWrite()
      ? `
        <form onsubmit="submitNewOntologyRelationship(event)" class="p-3 rounded-lg border border-white/[0.08] bg-white/[0.02] space-y-2 mb-4">
          <div class="text-xs font-semibold text-gray-300">Add Verified Join Relationship</div>
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
            <select id="ont-rel-left" class="input-dark text-xs px-2 py-1.5 rounded">${optsHtml}</select>
            <select id="ont-rel-right" class="input-dark text-xs px-2 py-1.5 rounded">${optsHtml}</select>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
            <input id="ont-rel-lcol" type="text" required placeholder="Left column (e.g. store_id)" class="input-dark text-xs px-2.5 py-1.5 rounded">
            <input id="ont-rel-rcol" type="text" required placeholder="Right column (e.g. store_id)" class="input-dark text-xs px-2.5 py-1.5 rounded">
            <select id="ont-rel-card" class="input-dark text-xs px-2 py-1.5 rounded">
              <option value="1:N">1:N</option>
              <option value="N:1" selected>N:1</option>
              <option value="1:1">1:1</option>
              <option value="M:N">M:N</option>
            </select>
          </div>
          <div class="flex gap-2">
            <input id="ont-rel-desc" type="text" placeholder="Join description..." class="input-dark text-xs px-2.5 py-1.5 rounded flex-1">
            <button type="submit" class="px-3 py-1.5 rounded text-xs font-medium bg-indigo-600 hover:bg-indigo-500 text-white">Add Join</button>
          </div>
        </form>
      `
      : '';

    const cards = rels.length
      ? rels
          .map((r) => {
            const keys = (r.join_keys || [])
              .map((k) => (k.expression ? k.expression : `${k.left_column} = ${k.right_column}`))
              .join(' AND ');
            const verifiedBadge = r.verified_by_data
              ? '<span class="text-[10px] px-1.5 py-0.5 rounded-full bg-cyan-500/15 text-cyan-300 border border-cyan-500/30 font-medium">Data-Verified</span>'
              : '';
            const certBtn = isOwner()
              ? `<button type="button" onclick="toggleOntologyCertify('relationship', '${r.id}', ${r.certification_status !== 'certified'})" class="px-2 py-0.5 rounded text-[11px] border ${r.certification_status === 'certified' ? 'border-amber-500/40 text-amber-300' : 'border-emerald-500/40 text-emerald-300'}">${r.certification_status === 'certified' ? 'Uncertify' : 'Certify'}</button>`
              : '';
            const delBtn =
              (isOwner() || (canWrite() && r.certification_status !== 'certified'))
                ? `<button type="button" onclick="deleteOntologyItem('relationships', '${r.id}')" class="px-2 py-0.5 rounded text-[11px] text-gray-500 hover:text-red-400">Delete</button>`
                : '';

            return `
              <div class="p-3.5 rounded-lg border border-white/[0.07] bg-white/[0.02] space-y-1.5">
                <div class="flex items-center justify-between gap-2 flex-wrap">
                  <div class="flex items-center gap-2 flex-wrap font-mono text-xs">
                    <span class="text-blue-300 font-semibold">${esc(r.left_table)}</span>
                    <span class="text-gray-500">&rarr;</span>
                    <span class="text-emerald-300 font-semibold">${esc(r.right_table)}</span>
                    <span class="text-[10px] px-1.5 py-0.5 rounded bg-purple-500/15 text-purple-300 border border-purple-500/30">${esc(r.cardinality)}</span>
                    ${verifiedBadge}
                    ${statusBadge(r.certification_status)}
                  </div>
                  <div class="flex items-center gap-1.5">${certBtn}${delBtn}</div>
                </div>
                <div class="text-[11px] font-mono text-gray-300 bg-black/25 px-2.5 py-1 rounded">ON ${esc(keys)}</div>
                ${r.description ? `<p class="text-xs text-gray-400">${esc(r.description)}</p>` : ''}
              </div>
            `;
          })
          .join('')
      : '<div class="py-10 text-center text-xs text-gray-500">No join relationships registered yet.</div>';

    container.innerHTML = `${addForm}<div class="space-y-2.5">${cards}</div>`;
  }

  function renderMetricsView(container, metrics) {
    const tables = (state.data.tables || []).map((t) => `${t.schema_slug}.${t.table_slug}`);
    const optsHtml =
      '<option value="">(Optional base table)</option>' +
      tables.map((fq) => `<option value="${esc(fq)}">${esc(fq)}</option>`).join('');

    const addForm = canWrite()
      ? `
        <form onsubmit="submitNewOntologyMetric(event)" class="p-3 rounded-lg border border-white/[0.08] bg-white/[0.02] space-y-2 mb-4">
          <div class="text-xs font-semibold text-gray-300">Add Reusable SQL Metric</div>
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
            <input id="ont-metric-name" type="text" required placeholder="Metric name (e.g. Food Cost %)" class="input-dark text-xs px-2.5 py-1.5 rounded">
            <select id="ont-metric-table" class="input-dark text-xs px-2 py-1.5 rounded">${optsHtml}</select>
            <input id="ont-metric-unit" type="text" placeholder="Unit (USD, %, hours)" class="input-dark text-xs px-2.5 py-1.5 rounded">
          </div>
          <input id="ont-metric-sql" type="text" required placeholder="Read-only SQL expression (e.g. SUM(net_sales))" class="input-dark text-xs font-mono px-2.5 py-1.5 rounded w-full">
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
            <input id="ont-metric-filters" type="text" placeholder="Required filters (comma-separated, e.g. cogs_covered = true)" class="input-dark text-xs px-2.5 py-1.5 rounded">
            <div class="flex gap-2">
              <input id="ont-metric-desc" type="text" placeholder="Description..." class="input-dark text-xs px-2.5 py-1.5 rounded flex-1">
              <button type="submit" class="px-3 py-1.5 rounded text-xs font-medium bg-indigo-600 hover:bg-indigo-500 text-white">Add</button>
            </div>
          </div>
        </form>
      `
      : '';

    const cards = metrics.length
      ? metrics
          .map((m) => {
            const filters = (m.required_filters || [])
              .map((f) => `<span class="text-[10px] px-1.5 py-0.5 rounded bg-amber-500/10 text-amber-300 border border-amber-500/20 font-mono">WHERE ${esc(f)}</span>`)
              .join(' ');
            const certBtn = isOwner()
              ? `<button type="button" onclick="toggleOntologyCertify('metric', '${m.id}', ${m.certification_status !== 'certified'})" class="px-2 py-0.5 rounded text-[11px] border ${m.certification_status === 'certified' ? 'border-amber-500/40 text-amber-300' : 'border-emerald-500/40 text-emerald-300'}">${m.certification_status === 'certified' ? 'Uncertify' : 'Certify'}</button>`
              : '';
            const delBtn =
              (isOwner() || (canWrite() && m.certification_status !== 'certified'))
                ? `<button type="button" onclick="deleteOntologyItem('metrics', '${m.id}')" class="px-2 py-0.5 rounded text-[11px] text-gray-500 hover:text-red-400">Delete</button>`
                : '';

            return `
              <div class="p-3.5 rounded-lg border border-white/[0.07] bg-white/[0.02] space-y-2">
                <div class="flex items-center justify-between gap-2 flex-wrap">
                  <div class="flex items-center gap-2 flex-wrap">
                    <span class="text-sm font-semibold text-gray-100">${esc(m.name)}</span>
                    ${m.unit ? `<span class="text-[10px] px-1.5 py-0.5 rounded bg-white/[0.06] text-gray-300 font-mono">${esc(m.unit)}</span>` : ''}
                    ${statusBadge(m.certification_status)}
                  </div>
                  <div class="flex items-center gap-1.5">
                    <button type="button" onclick="testOntologyMetricSql('${m.id}')" class="px-2 py-0.5 rounded text-[11px] border border-cyan-500/40 text-cyan-300 hover:bg-cyan-500/10">Test SQL</button>
                    ${certBtn}
                    ${delBtn}
                  </div>
                </div>
                ${m.description ? `<p class="text-xs text-gray-400">${esc(m.description)}</p>` : ''}
                <pre class="text-[11px] font-mono text-cyan-300 bg-black/30 px-2.5 py-1.5 rounded overflow-x-auto">${esc(m.sql_expression)}</pre>
                <div class="flex flex-wrap items-center gap-1.5 text-[11px]">
                  ${m.base_table ? `<span class="text-gray-400 font-mono">Base: ${esc(m.base_table)}</span>` : ''}
                  ${filters}
                </div>
                <div id="metric-test-out-${m.id}" class="hidden text-[11px] font-mono p-2 rounded bg-black/30 border border-white/[0.06]"></div>
              </div>
            `;
          })
          .join('')
      : '<div class="py-10 text-center text-xs text-gray-500">No semantic metrics defined yet.</div>';

    container.innerHTML = `${addForm}<div class="space-y-2.5">${cards}</div>`;
  }

  // ── Actions ────────────────────────────────────────────────────────────────

  window.toggleOntologySetting = async function (field, value) {
    try {
      const updated = await apiFetch('/settings', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ [field]: Boolean(value) }),
      });
      if (state.data) state.data.settings = updated;
      toast('Ontology settings updated', 'success');
    } catch (err) {
      toast(`Failed to update settings: ${err.message}`, 'error');
      await refreshOntology();
    }
  };

  window.triggerOntologyProfile = async function () {
    toast('Running deterministic DuckDB data profiler...', 'info');
    try {
      const res = await apiFetch('/profile', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      toast(
        `Profiled ${res.tables_profiled}/${res.tables_total} tables (${res.columns_profiled} columns, ${res.pii_columns_redacted} PII redacted)`,
        'success'
      );
      await refreshOntology();
    } catch (err) {
      toast(`Profiling failed: ${err.message}`, 'error');
    }
  };

  window.triggerOntologyCompile = async function () {
    toast('Starting opt-in LLM ontology auto-compiler...', 'info');
    try {
      const job = await apiFetch('/compile', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ include_relationships: true }),
      });
      state.activeJob = job;
      renderControls();
      if (job.status === 'running' && job.job_id) {
        if (state.compilePollTimer) clearInterval(state.compilePollTimer);
        state.compilePollTimer = setInterval(async () => {
          try {
            const latest = await apiFetch(`/jobs/${encodeURIComponent(job.job_id)}`);
            state.activeJob = latest;
            renderControls();
            if (latest.status !== 'running') {
              clearInterval(state.compilePollTimer);
              state.compilePollTimer = null;
              toast(`Auto-compile ${latest.status}`, latest.status === 'completed' ? 'success' : 'error');
              await refreshOntology();
            }
          } catch (_e) {
            clearInterval(state.compilePollTimer);
            state.compilePollTimer = null;
          }
        }, 2000);
      } else {
        await refreshOntology();
      }
    } catch (err) {
      toast(`Auto-compile unavailable: ${err.message}`, 'error');
    }
  };

  window.toggleOntologyCertify = async function (kind, id, certify) {
    try {
      await apiFetch(`/${kind}/${id}/${certify ? 'certify' : 'uncertify'}`, { method: 'POST' });
      toast(certify ? 'Certified successfully' : 'Returned to draft', 'success');
      await refreshOntology();
    } catch (err) {
      toast(`Certification action failed: ${err.message}`, 'error');
    }
  };

  window.deleteOntologyItem = async function (collection, id) {
    try {
      await apiFetch(`/${collection}/${id}`, { method: 'DELETE' });
      toast('Deleted', 'success');
      await refreshOntology();
    } catch (err) {
      toast(`Delete failed: ${err.message}`, 'error');
    }
  };

  window.submitNewOntologyTerm = async function (ev) {
    ev.preventDefault();
    const name = document.getElementById('ont-new-term-name').value.trim();
    const description = document.getElementById('ont-new-term-desc').value.trim();
    const synonyms = document
      .getElementById('ont-new-term-synonyms')
      .value.split(',')
      .map((s) => s.trim())
      .filter(Boolean);
    try {
      await apiFetch('/terms', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name, description, synonyms }),
      });
      toast(`Term '${name}' added`, 'success');
      await refreshOntology();
    } catch (err) {
      toast(`Failed to add term: ${err.message}`, 'error');
    }
  };

  window.submitNewOntologyRelationship = async function (ev) {
    ev.preventDefault();
    const left_table = document.getElementById('ont-rel-left').value;
    const right_table = document.getElementById('ont-rel-right').value;
    const left_column = document.getElementById('ont-rel-lcol').value.trim();
    const right_column = document.getElementById('ont-rel-rcol').value.trim();
    const cardinality = document.getElementById('ont-rel-card').value;
    const description = document.getElementById('ont-rel-desc').value.trim();
    try {
      await apiFetch('/relationships', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          left_table,
          right_table,
          join_keys: [{ left_column, right_column }],
          cardinality,
          description: description || null,
        }),
      });
      toast('Join relationship added', 'success');
      await refreshOntology();
    } catch (err) {
      toast(`Failed to add relationship: ${err.message}`, 'error');
    }
  };

  window.submitNewOntologyMetric = async function (ev) {
    ev.preventDefault();
    const name = document.getElementById('ont-metric-name').value.trim();
    const base_table = document.getElementById('ont-metric-table').value || null;
    const unit = document.getElementById('ont-metric-unit').value.trim() || null;
    const sql_expression = document.getElementById('ont-metric-sql').value.trim();
    const required_filters = document
      .getElementById('ont-metric-filters')
      .value.split(',')
      .map((s) => s.trim())
      .filter(Boolean);
    const description = document.getElementById('ont-metric-desc').value.trim();
    try {
      await apiFetch('/metrics', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name,
          base_table,
          unit,
          sql_expression,
          required_filters,
          description,
        }),
      });
      toast(`Metric '${name}' added`, 'success');
      await refreshOntology();
    } catch (err) {
      toast(`Failed to add metric: ${err.message}`, 'error');
    }
  };

  window.testOntologyMetricSql = async function (metricId) {
    const outEl = document.getElementById(`metric-test-out-${metricId}`);
    if (outEl) {
      outEl.classList.remove('hidden');
      outEl.textContent = 'Running DuckDB preview...';
    }
    try {
      const res = await apiFetch(`/metrics/${metricId}/test`, { method: 'POST' });
      if (!outEl) return;
      if (res.ok) {
        outEl.innerHTML = `<div class="text-emerald-400">OK (${res.execution_ms}ms) &mdash; ${res.row_count} row(s)</div><pre class="text-gray-300 mt-1 overflow-x-auto">${esc(JSON.stringify(res.rows.slice(0, 5)))}</pre>`;
      } else {
        outEl.innerHTML = `<div class="text-red-400">Error: ${esc(res.error || 'Execution failed')}</div>`;
      }
    } catch (err) {
      if (outEl) outEl.innerHTML = `<div class="text-red-400">${esc(err.message)}</div>`;
    }
  };

  window.openOntologyImportModal = function () {
    const m = document.getElementById('ontology-import-modal');
    if (m) m.classList.remove('hidden');
  };

  window.closeOntologyImportModal = function () {
    const m = document.getElementById('ontology-import-modal');
    if (m) m.classList.add('hidden');
  };

  window.submitOntologyImport = async function (ev) {
    ev.preventDefault();
    const content = document.getElementById('ont-import-textarea').value;
    const replace = document.getElementById('ont-import-replace').checked;
    const force = document.getElementById('ont-import-force').checked;
    try {
      const res = await apiFetch(
        `/import?format=ossie&replace=${replace ? 'true' : 'false'}&force_overwrite_certified=${force ? 'true' : 'false'}`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ content }),
        }
      );
      const skippedNote =
        res.skipped_certified && res.skipped_certified.length
          ? ` (${res.skipped_certified.length} certified protected)`
          : '';
      toast(
        `Imported ${res.tables_upserted} tables, ${res.terms_upserted} terms, ${res.relationships_upserted} joins, ${res.metrics_upserted} metrics${skippedNote}`,
        'success'
      );
      window.closeOntologyImportModal();
      await refreshOntology();
    } catch (err) {
      toast(`Import failed: ${err.message}`, 'error');
    }
  };

  // ── Table-Level Semantics & Profile Panel (in Table Details Drawer) ────────

  window.loadTableSemanticsTab = async function (catalogSlug, schemaSlug, tableSlug, tableId) {
    const container = document.getElementById('drawer-tab-semantics');
    if (!container) return;
    if (!catalogSlug || (!tableSlug && !tableId)) {
      container.innerHTML = '<div class="py-6 text-center text-xs text-gray-500">Select a catalog table to view semantics & column profiles.</div>';
      return;
    }

    container.innerHTML = '<div class="py-8 text-center text-xs text-gray-500">Loading table semantics & column profiles...</div>';
    try {
      const resp = await fetch(`/api/catalogs/${encodeURIComponent(catalogSlug)}/ontology?format=json`, {
        credentials: 'include',
      });
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const ont = await resp.json();
      const access = ont.access_level || 'read';
      const tbl = (ont.tables || []).find(
        (t) =>
          (tableId && String(t.table_id) === String(tableId)) ||
          ((t.schema_slug || '').toLowerCase() === String(schemaSlug || '').toLowerCase() &&
            (t.table_slug || '').toLowerCase() === String(tableSlug || '').toLowerCase())
      );
      if (!tbl) {
        container.innerHTML = '<div class="py-6 text-center text-xs text-gray-500">No semantic metadata recorded for this table yet.</div>';
        return;
      }

      const depBanner = tbl.deprecated
        ? `<div class="p-3 rounded-lg bg-amber-500/15 border border-amber-500/40 text-xs text-amber-300">
            <strong>Deprecated Table</strong>${tbl.use_instead ? ` &mdash; Use <code class="font-mono">${esc(tbl.use_instead)}</code> instead.` : ''}
          </div>`
        : '';

      const pks = (tbl.primary_keys || []).map((k) => `<span class="text-[10px] px-1.5 py-0.5 rounded bg-blue-500/15 text-blue-300 font-mono">${esc(k)}</span>`).join(' ');
      const rules = (tbl.business_rules || []).map((r) => `<li class="text-xs text-gray-300">&bull; ${esc(r)}</li>`).join('');

      const colsHtml = (tbl.columns || []).length
        ? tbl.columns
            .map((c) => {
              const isPii = c.semantic_role === 'pii';
              const nullPct = c.null_rate !== null && c.null_rate !== undefined ? `${Math.round(c.null_rate * 100)}% null` : '';
              const chips =
                !isPii && c.distinct_values && c.distinct_values.length
                  ? `<div class="flex flex-wrap gap-1 mt-1.5">${c.distinct_values
                      .slice(0, 12)
                      .map((v) => `<span class="text-[10px] px-1.5 py-0.5 rounded bg-white/[0.05] text-gray-300 font-mono">${esc(v)}</span>`)
                      .join('')}${c.distinct_values.length > 12 ? `<span class="text-[10px] text-gray-500">+${c.distinct_values.length - 12} more</span>` : ''}</div>`
                  : '';
              return `
                <div class="p-2.5 rounded-lg border border-white/[0.06] bg-white/[0.02]">
                  <div class="flex items-center justify-between gap-2 flex-wrap">
                    <span class="font-mono text-xs font-semibold text-gray-200">${esc(c.column_name)}</span>
                    <div class="flex items-center gap-1.5 flex-wrap">
                      ${isPii ? '<span class="text-[10px] px-1.5 py-0.5 rounded bg-rose-500/20 text-rose-300 border border-rose-500/30 font-semibold">PII Redacted</span>' : ''}
                      ${c.semantic_role && !isPii ? `<span class="text-[10px] px-1.5 py-0.5 rounded bg-indigo-500/15 text-indigo-300 font-mono">${esc(c.semantic_role)}</span>` : ''}
                      ${c.is_unique ? '<span class="text-[10px] px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 font-mono">unique</span>' : ''}
                      ${nullPct ? `<span class="text-[10px] px-1.5 py-0.5 rounded bg-white/[0.05] text-gray-400 font-mono">${nullPct}</span>` : ''}
                      ${c.unit ? `<span class="text-[10px] px-1.5 py-0.5 rounded bg-cyan-500/15 text-cyan-300 font-mono">${esc(c.unit)}</span>` : ''}
                    </div>
                  </div>
                  ${c.description ? `<p class="text-[11px] text-gray-400 mt-1">${esc(c.description)}</p>` : ''}
                  ${chips}
                </div>
              `;
            })
            .join('')
        : '<div class="text-xs text-gray-500">No column profiles yet. Run the Profiler from the Catalog Ontology drawer.</div>';

      const openCatalogBtn = `<button type="button" onclick="openCatalogOntology('${esc(catalogSlug)}', '${esc(ont.catalog_name || catalogSlug)}', '${esc(access)}')" class="text-xs text-indigo-400 hover:text-indigo-300 font-medium">Open Full Catalog Ontology &rarr;</button>`;

      container.innerHTML = `
        ${depBanner}
        <div class="p-3.5 rounded-lg border border-white/[0.07] bg-white/[0.02] space-y-2">
          <div class="flex items-center justify-between gap-2">
            <div class="flex items-center gap-2">
              <span class="text-xs font-semibold text-gray-200 uppercase tracking-wider">Table Semantics</span>
              ${statusBadge(tbl.certification_status)}
            </div>
            ${openCatalogBtn}
          </div>
          <div class="text-xs text-gray-300"><span class="text-gray-500">Grain:</span> ${esc(tbl.grain || 'Not specified')}</div>
          ${pks ? `<div class="flex items-center gap-1.5 flex-wrap text-xs"><span class="text-gray-500">Primary Keys:</span> ${pks}</div>` : ''}
          ${rules ? `<div class="pt-1"><div class="text-[11px] text-gray-500 mb-1">Business Rules</div><ul class="space-y-0.5">${rules}</ul></div>` : ''}
        </div>
        <div class="space-y-2">
          <div class="text-xs font-semibold text-gray-300 uppercase tracking-wider">Column Profiles</div>
          ${colsHtml}
        </div>
      `;
    } catch (err) {
      container.innerHTML = `<div class="p-3 rounded-lg bg-red-500/10 border border-red-500/30 text-xs text-red-400">Failed to load table semantics: ${esc(err.message)}</div>`;
    }
  };
})();
