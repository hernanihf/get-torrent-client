// get-torrent WebUI Client (Transmission RPC Compatible)
(() => {
  const RPC_URL = '/transmission/rpc';
  let sessionId = '';
  let torrents = [];
  let session = {};
  let currentFilter = 'all';
  let searchQuery = '';
  let sortKey = null;
  let sortDir = 'asc';
  let activeTorrentToRemove = null;
  let activeTorrentToLocate = null;
  let activeTorrentToRename = null;

  // Formatting utilities
  function formatBytes(bytes) {
    if (!bytes || bytes <= 0) return '0 B';
    const k = 1024;
    const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
  }

  function formatSpeed(bytesPerSec) {
    if (!bytesPerSec || bytesPerSec <= 0) return '0.0 KB/s';
    if (bytesPerSec < 1024 * 1024) {
      return (bytesPerSec / 1024).toFixed(1) + ' KB/s';
    }
    return (bytesPerSec / (1024 * 1024)).toFixed(2) + ' MB/s';
  }

  function formatETA(seconds) {
    if (seconds < 0 || seconds == null || seconds >= 3600000) return 'Unknown';
    if (seconds === 0) return 'Done';
    const h = Math.floor(seconds / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    const s = seconds % 60;
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
  }

  function mapStatus(status) {
    // Status can be string or Transmission integer code
    if (typeof status === 'string') {
      return { key: status.toLowerCase(), label: status };
    }
    switch (status) {
      case 0: return { key: 'stopped', label: 'Paused' };
      case 1: return { key: 'queued', label: 'Queued Check' };
      case 2: return { key: 'checking', label: 'Checking' };
      case 3: return { key: 'queued', label: 'Queued Download' };
      case 4: return { key: 'downloading', label: 'Downloading' };
      case 5: return { key: 'queued', label: 'Queued Seed' };
      case 6: return { key: 'seeding', label: 'Seeding' };
      default: return { key: 'unknown', label: 'Unknown' };
    }
  }

  function securityBadge(t) {
    const status = t.securityStatus || 'pending';
    switch (status) {
      case 'clean':
        return '<span class="security-badge clean" title="Verified Clean">🛡️ Clean</span>';
      case 'threat_detected':
        return `<span class="security-badge threat" title="${escapeHtml(t.securityThreat || 'Unknown threat')}">🚨 ${escapeHtml(t.securityThreat || 'Threat')}</span>`;
      case 'scanning':
        return '<span class="security-badge scanning">🔍 Scanning…</span>';
      case 'skipped':
        return '<span class="security-badge skipped" title="Security scan skipped">⏭️ Skipped</span>';
      default:
        return '';
    }
  }

  // Core Transmission RPC Client
  async function rpcCall(method, args = {}) {
    const body = JSON.stringify({ method, arguments: args, tag: Date.now() });

    const makeRequest = async (token) => {
      const headers = { 'Content-Type': 'application/json' };
      if (token) headers['X-Transmission-Session-Id'] = token;
      return fetch(RPC_URL, { method: 'POST', headers, body });
    };

    let response = await makeRequest(sessionId);

    // Handle CSRF 409 conflict transparently
    if (response.status === 409) {
      const newSession = response.headers.get('X-Transmission-Session-Id');
      if (newSession) {
        sessionId = newSession;
        response = await makeRequest(sessionId);
      }
    }

    if (!response.ok) {
      throw new Error(`RPC call failed with HTTP ${response.status}`);
    }

    const data = await response.json();
    if (data.result !== 'success') {
      throw new Error(`RPC Error (${method}): ${data.result}`);
    }
    return data.arguments || {};
  }

  // Polling data
  async function refreshData() {
    try {
      const [torrentData, sessionData] = await Promise.all([
        rpcCall('torrent-get', {
          fields: [
            'id', 'name', 'status', 'totalSize', 'percentDone',
            'rateDownload', 'rateUpload', 'leftUntilDone', 'peersConnected',
            'uploadedEver', 'downloadedEver', 'eta', 'metadataPercentComplete', 'magnetLink',
            'securityStatus', 'securityThreat', 'queuePosition', 'downloadDir'
          ]
        }),
        rpcCall('session-get')
      ]);

      torrents = torrentData.torrents || [];
      torrents.sort((a, b) => (a.queuePosition ?? 0) - (b.queuePosition ?? 0));
      session = sessionData || {};

      updateHeaderStats();
      renderTorrents();
      document.getElementById('connection-status').textContent = '● Connected to /transmission/rpc';
      document.getElementById('connection-status').className = 'status-online';
    } catch (err) {
      console.warn('Refresh error:', err);
      document.getElementById('connection-status').textContent = '○ Disconnected / Reconnecting...';
      document.getElementById('connection-status').className = 'status-offline';
    }
  }

  function updateHeaderStats() {
    let totalDownSpeed = 0;
    let totalUpSpeed = 0;
    torrents.forEach(t => {
      totalDownSpeed += (t.rateDownload || 0);
      totalUpSpeed += (t.rateUpload || 0);
    });

    document.getElementById('stat-down-speed').textContent = formatSpeed(totalDownSpeed);
    document.getElementById('stat-up-speed').textContent = formatSpeed(totalUpSpeed);

    if (session['download-dir-free-space'] !== undefined) {
      document.getElementById('stat-free-space').textContent = formatBytes(session['download-dir-free-space']);
    }
    if (session['download-dir']) {
      document.getElementById('session-download-dir').textContent = `Download Dir: ${session['download-dir']}`;
    }
  }

  function renderTorrents() {
    const tbody = document.getElementById('torrent-list');
    const emptyState = document.getElementById('empty-state');

    // Counts for filter pills
    let countAll = torrents.length;
    let countDownloading = 0;
    let countSeeding = 0;
    let countPaused = 0;

    torrents.forEach(t => {
      const st = mapStatus(t.status).key;
      if (st === 'downloading') countDownloading++;
      else if (st === 'seeding') countSeeding++;
      else if (st === 'stopped' || st === 'paused') countPaused++;
    });

    document.getElementById('count-all').textContent = countAll;
    document.getElementById('count-downloading').textContent = countDownloading;
    document.getElementById('count-seeding').textContent = countSeeding;
    document.getElementById('count-paused').textContent = countPaused;

    // Filtering
    const filtered = torrents.filter(t => {
      const st = mapStatus(t.status).key;
      if (currentFilter === 'downloading' && st !== 'downloading') return false;
      if (currentFilter === 'seeding' && st !== 'seeding') return false;
      if (currentFilter === 'paused' && st !== 'stopped' && st !== 'paused') return false;
      if (searchQuery && !t.name.toLowerCase().includes(searchQuery.toLowerCase())) return false;
      return true;
    });

    // Sorting
    if (sortKey) {
      const dir = sortDir === 'asc' ? 1 : -1;
      const etaRank = (t) => {
        if ((t.percentDone || 0) >= 1.0) return 0; // complete first in asc
        if (t.eta == null || t.eta < 0 || t.eta >= 3600000) return Number.MAX_SAFE_INTEGER;
        return t.eta;
      };
      filtered.sort((a, b) => {
        let cmp = 0;
        switch (sortKey) {
          case 'name':
            cmp = (a.name || '').localeCompare(b.name || '', undefined, { sensitivity: 'base' });
            break;
          case 'status':
            cmp = mapStatus(a.status).label.localeCompare(mapStatus(b.status).label);
            break;
          case 'size':
            cmp = (a.totalSize || 0) - (b.totalSize || 0);
            break;
          case 'progress':
            cmp = (a.percentDone || 0) - (b.percentDone || 0);
            break;
          case 'speed':
            cmp = (a.rateDownload || 0) - (b.rateDownload || 0);
            if (cmp === 0) cmp = (a.rateUpload || 0) - (b.rateUpload || 0);
            break;
          case 'peers':
            cmp = (a.peersConnected || 0) - (b.peersConnected || 0);
            break;
          case 'eta':
            cmp = etaRank(a) - etaRank(b);
            break;
        }
        if (cmp !== 0) return cmp * dir;
        return (a.queuePosition ?? 0) - (b.queuePosition ?? 0);
      });
    }

    if (filtered.length === 0) {
      tbody.innerHTML = '';
      emptyState.style.display = 'flex';
      return;
    }
    emptyState.style.display = 'none';

    tbody.innerHTML = filtered.map(t => {
      const st = mapStatus(t.status);
      const isComplete = t.percentDone >= 1.0;
      const pctDisplay = (t.percentDone * 100).toFixed(1);
      const isPaused = st.key === 'stopped' || st.key === 'paused';

      return `
        <tr data-id="${t.id}">
          <td class="col-name">
            <div class="torrent-title" title="${escapeHtml(t.name)}">${escapeHtml(t.name)}</div>
            <div class="torrent-sub">${formatBytes(t.downloadedEver || 0)} of ${formatBytes(t.totalSize)} ${securityBadge(t)}</div>
          </td>
          <td class="col-status">
            <span class="status-pill ${st.key}">${st.label}</span>
          </td>
          <td class="col-size">${formatBytes(t.totalSize)}</td>
          <td class="col-progress">
            <div class="progress-bar-container">
              <div class="progress-track">
                <div class="progress-fill ${isComplete ? 'seeding' : ''}" style="width: ${pctDisplay}%"></div>
              </div>
              <span class="progress-text">${pctDisplay}%</span>
            </div>
          </td>
          <td class="col-speed">
            <div><span class="stat-icon down">↓</span> ${formatSpeed(t.rateDownload)}</div>
            <div><span class="stat-icon up">↑</span> ${formatSpeed(t.rateUpload)}</div>
          </td>
          <td class="col-peers">${t.peersConnected || 0}</td>
          <td class="col-eta">${isComplete ? 'Complete' : formatETA(t.eta)}</td>
          <td class="col-actions">
            <button class="btn btn-sm btn-secondary btn-action-move-up" data-id="${t.id}" title="Move Up">▲</button>
            <button class="btn btn-sm btn-secondary btn-action-move-down" data-id="${t.id}" title="Move Down">▼</button>
            ${isPaused
              ? `<button class="btn btn-sm btn-secondary btn-action-start" data-id="${t.id}" title="Start">▶️</button>`
              : `<button class="btn btn-sm btn-secondary btn-action-stop" data-id="${t.id}" title="Pause">⏸️</button>`
            }
            <button class="btn btn-sm btn-secondary btn-action-location" data-id="${t.id}" data-name="${escapeHtml(t.name)}" data-dir="${escapeHtml(t.downloadDir || '')}" title="Set Location">📁</button>
            <button class="btn btn-sm btn-secondary btn-action-rename" data-id="${t.id}" data-name="${escapeHtml(t.name)}" title="Rename">✏️</button>
            <button class="btn btn-sm btn-danger btn-action-remove" data-id="${t.id}" data-name="${escapeHtml(t.name)}" title="Remove">🗑️</button>
          </td>
        </tr>
      `;
    }).join('');
  }

  function escapeHtml(str) {
    if (!str) return '';
    return str.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  }

  // Event handlers
  function setupEvents() {
    // Column sorting (asc / desc / default queue order)
    const defaultDescKeys = new Set(['size', 'progress', 'speed', 'peers']);
    const updateSortHeaders = () => {
      document.querySelectorAll('.torrent-table th.sortable').forEach(th => {
        const indicator = th.querySelector('.sort-indicator');
        if (th.dataset.sort === sortKey) {
          th.classList.add('sort-active');
          if (indicator) indicator.textContent = sortDir === 'asc' ? '▲' : '▼';
        } else {
          th.classList.remove('sort-active');
          if (indicator) indicator.textContent = '↕';
        }
      });
    };
    document.querySelectorAll('.torrent-table th.sortable').forEach(th => {
      th.addEventListener('click', () => {
        const key = th.dataset.sort;
        const initialDir = defaultDescKeys.has(key) ? 'desc' : 'asc';
        if (sortKey !== key) {
          sortKey = key;
          sortDir = initialDir;
        } else if (sortDir === initialDir) {
          sortDir = initialDir === 'asc' ? 'desc' : 'asc';
        } else {
          sortKey = null;
          sortDir = 'asc';
        }
        updateSortHeaders();
        renderTorrents();
      });
    });

    // Filter tabs
    document.querySelectorAll('.filter-tab').forEach(tab => {
      tab.addEventListener('click', () => {
        document.querySelectorAll('.filter-tab').forEach(t => t.classList.remove('active'));
        tab.classList.add('active');
        currentFilter = tab.dataset.filter;
        renderTorrents();
      });
    });

    // Search input
    document.getElementById('search-input').addEventListener('input', (e) => {
      searchQuery = e.target.value.trim();
      renderTorrents();
    });

    // Start / Stop All
    document.getElementById('btn-start-all').addEventListener('click', async () => {
      try {
        await rpcCall('torrent-start');
        await refreshData();
      } catch (err) { alert(err.message); }
    });

    document.getElementById('btn-stop-all').addEventListener('click', async () => {
      try {
        await rpcCall('torrent-stop');
        await refreshData();
      } catch (err) { alert(err.message); }
    });

    const openDownloadsFolder = async () => {
      try {
        const res = await rpcCall('open-download-dir');
        if (res && res.opened === false) {
          alert(res.message || `Download directory: ${res.path}`);
        }
      } catch (err) { alert(err.message); }
    };

    const btnOpenFolder = document.getElementById('btn-open-folder');
    if (btnOpenFolder) {
      btnOpenFolder.addEventListener('click', openDownloadsFolder);
    }

    // Delegated row action buttons
    document.getElementById('torrent-list').addEventListener('click', async (e) => {
      const target = e.target.closest('button');
      if (!target) return;
      const id = parseInt(target.dataset.id, 10);

      if (target.classList.contains('btn-action-move-up')) {
        await rpcCall('queue-move-up', { ids: [id] });
        await refreshData();
      } else if (target.classList.contains('btn-action-move-down')) {
        await rpcCall('queue-move-down', { ids: [id] });
        await refreshData();
      } else if (target.classList.contains('btn-action-start')) {
        await rpcCall('torrent-start', { ids: [id] });
        await refreshData();
      } else if (target.classList.contains('btn-action-stop')) {
        await rpcCall('torrent-stop', { ids: [id] });
        await refreshData();
      } else if (target.classList.contains('btn-action-location')) {
        activeTorrentToLocate = { id, name: target.dataset.name };
        document.getElementById('location-torrent-name').textContent = activeTorrentToLocate.name;
        document.getElementById('location-input').value = target.dataset.dir || session['download-dir'] || '';
        document.getElementById('location-move-data').checked = true;
        openModal('modal-location');
      } else if (target.classList.contains('btn-action-rename')) {
        activeTorrentToRename = { id, name: target.dataset.name };
        document.getElementById('rename-old-path').value = target.dataset.name;
        document.getElementById('rename-new-name').value = target.dataset.name;
        openModal('modal-rename');
      } else if (target.classList.contains('btn-action-remove')) {
        activeTorrentToRemove = { id, name: target.dataset.name };
        document.getElementById('remove-torrent-name').textContent = activeTorrentToRemove.name;
        document.getElementById('remove-delete-data').checked = false;
        openModal('modal-remove');
      }
    });

    // Confirm set location
    document.getElementById('btn-confirm-location').addEventListener('click', async () => {
      if (!activeTorrentToLocate) return;
      const location = document.getElementById('location-input').value.trim();
      const move = document.getElementById('location-move-data').checked;
      if (!location) return;
      try {
        await rpcCall('torrent-set-location', {
          ids: [activeTorrentToLocate.id],
          location,
          move
        });
        closeModal('modal-location');
        await refreshData();
      } catch (err) { alert(err.message); }
    });

    // Confirm rename path
    document.getElementById('btn-confirm-rename').addEventListener('click', async () => {
      if (!activeTorrentToRename) return;
      const path = document.getElementById('rename-old-path').value.trim();
      const name = document.getElementById('rename-new-name').value.trim();
      if (!path || !name) return;
      try {
        await rpcCall('torrent-rename-path', {
          ids: [activeTorrentToRename.id],
          path,
          name
        });
        closeModal('modal-rename');
        await refreshData();
      } catch (err) { alert(err.message); }
    });

    // Confirm remove
    document.getElementById('btn-confirm-remove').addEventListener('click', async () => {
      if (!activeTorrentToRemove) return;
      const deleteData = document.getElementById('remove-delete-data').checked;
      try {
        await rpcCall('torrent-remove', {
          ids: [activeTorrentToRemove.id],
          'delete-local-data': deleteData
        });
        closeModal('modal-remove');
        await refreshData();
      } catch (err) { alert(err.message); }
    });

    // Add Torrent Modal
    document.getElementById('btn-add-torrent').addEventListener('click', () => {
      document.getElementById('magnet-input').value = '';
      document.getElementById('torrent-file-input').value = '';
      document.getElementById('add-download-dir').value = session['download-dir'] || '';
      openModal('modal-add');
    });

    document.getElementById('btn-submit-add').addEventListener('click', async () => {
      const magnet = document.getElementById('magnet-input').value.trim();
      const fileInput = document.getElementById('torrent-file-input');
      const downloadDir = document.getElementById('add-download-dir').value.trim();
      const paused = !document.getElementById('add-start-now').checked;

      try {
        if (fileInput.files.length > 0) {
          const file = fileInput.files[0];
          const reader = new FileReader();
          reader.onload = async () => {
            const base64 = reader.result.split(',')[1];
            await rpcCall('torrent-add', {
              metainfo: base64,
              paused,
              ...(downloadDir ? { 'download-dir': downloadDir } : {})
            });
            closeModal('modal-add');
            await refreshData();
          };
          reader.readAsDataURL(file);
        } else if (magnet) {
          await rpcCall('torrent-add', {
            filename: magnet,
            paused,
            ...(downloadDir ? { 'download-dir': downloadDir } : {})
          });
          closeModal('modal-add');
          await refreshData();
        } else {
          alert('Please enter a magnet link or select a .torrent file.');
        }
      } catch (err) {
        alert(err.message);
      }
    });

    // Settings Modal
    document.getElementById('btn-settings').addEventListener('click', () => {
      document.getElementById('setting-download-dir').value = session['download-dir'] || '';
      document.getElementById('setting-limit-down').value = session['speed-limit-down'] ? Math.round(session['speed-limit-down'] / 1024) : 0;
      document.getElementById('setting-limit-down-enabled').checked = !!session['speed-limit-down-enabled'];
      document.getElementById('setting-limit-up').value = session['speed-limit-up'] ? Math.round(session['speed-limit-up'] / 1024) : 0;
      document.getElementById('setting-limit-up-enabled').checked = !!session['speed-limit-up-enabled'];
      document.getElementById('setting-peer-port').textContent = `Peer Port: ${session['peer-port'] || '-'}`;
      document.getElementById('port-test-result').textContent = '';
      // Security settings
      document.getElementById('setting-security-enabled').checked = !!session['security-enabled'];
      document.getElementById('setting-security-clamav-addr').value = session['security-clamav-addr'] || '';
      document.getElementById('setting-security-action').value = session['security-action-on-threat'] || 'pause';

      // Queue settings
      document.getElementById('setting-download-queue-enabled').checked = !!session['download-queue-enabled'];
      document.getElementById('setting-download-queue-size').value = session['download-queue-size'] || 5;
      document.getElementById('setting-seed-queue-enabled').checked = !!session['seed-queue-enabled'];
      document.getElementById('setting-seed-queue-size').value = session['seed-queue-size'] || 10;
      document.getElementById('setting-queue-stalled-enabled').checked = !!session['queue-stalled-enabled'];
      document.getElementById('setting-queue-stalled-minutes').value = session['queue-stalled-minutes'] || 30;

      // Blocklist settings
      document.getElementById('setting-blocklist-enabled').checked = !!session['blocklist-enabled'];
      document.getElementById('setting-blocklist-url').value = session['blocklist-url'] || '';
      const blStatus = document.getElementById('blocklist-status');
      if (blStatus) {
        blStatus.textContent = session['blocklist-size'] ? `${session['blocklist-size']} rules active` : '0 rules';
      }

      // Encryption setting
      const encSelect = document.getElementById('setting-encryption');
      if (encSelect) {
        encSelect.value = session['encryption'] || 'tolerated';
      }
      openModal('modal-settings');
    });

    document.getElementById('btn-test-port').addEventListener('click', async () => {
      const resSpan = document.getElementById('port-test-result');
      resSpan.textContent = 'Testing...';
      resSpan.className = 'port-result';
      try {
        const res = await rpcCall('port-test');
        if (res['port-is-open']) {
          resSpan.textContent = 'OPEN (Reachable)';
          resSpan.className = 'port-result open';
        } else {
          resSpan.textContent = 'CLOSED';
          resSpan.className = 'port-result closed';
        }
      } catch (err) {
        resSpan.textContent = 'Error testing port';
      }
    });

    const btnUpdateBlocklist = document.getElementById('btn-update-blocklist');
    if (btnUpdateBlocklist) {
      btnUpdateBlocklist.addEventListener('click', async () => {
        const blStatus = document.getElementById('blocklist-status');
        blStatus.textContent = 'Updating...';
        try {
          const res = await rpcCall('blocklist-update');
          blStatus.textContent = `Updated: ${res['blocklist-size']} rules loaded`;
        } catch (err) {
          blStatus.textContent = `Error: ${err.message}`;
        }
      });
    }

    document.getElementById('btn-submit-settings').addEventListener('click', async () => {
      const downloadDir = document.getElementById('setting-download-dir').value.trim();
      const downLimit = parseInt(document.getElementById('setting-limit-down').value, 10) * 1024;
      const downEnabled = document.getElementById('setting-limit-down-enabled').checked;
      const upLimit = parseInt(document.getElementById('setting-limit-up').value, 10) * 1024;
      const upEnabled = document.getElementById('setting-limit-up-enabled').checked;
      const securityEnabled = document.getElementById('setting-security-enabled').checked;
      const securityClamAVAddr = document.getElementById('setting-security-clamav-addr').value.trim();
      const securityAction = document.getElementById('setting-security-action').value;

      const dlQueueEnabled = document.getElementById('setting-download-queue-enabled').checked;
      const dlQueueSize = parseInt(document.getElementById('setting-download-queue-size').value, 10) || 5;
      const seedQueueEnabled = document.getElementById('setting-seed-queue-enabled').checked;
      const seedQueueSize = parseInt(document.getElementById('setting-seed-queue-size').value, 10) || 10;
      const queueStalledEnabled = document.getElementById('setting-queue-stalled-enabled').checked;
      const queueStalledMinutes = parseInt(document.getElementById('setting-queue-stalled-minutes').value, 10) || 30;

      const blocklistEnabled = document.getElementById('setting-blocklist-enabled').checked;
      const blocklistURL = document.getElementById('setting-blocklist-url').value.trim();
      const encryption = document.getElementById('setting-encryption') ? document.getElementById('setting-encryption').value : 'tolerated';

      try {
        await rpcCall('session-set', {
          'download-dir': downloadDir,
          'speed-limit-down': downLimit,
          'speed-limit-down-enabled': downEnabled,
          'speed-limit-up': upLimit,
          'speed-limit-up-enabled': upEnabled,
          'security-enabled': securityEnabled,
          'security-clamav-addr': securityClamAVAddr,
          'security-action-on-threat': securityAction,
          'download-queue-enabled': dlQueueEnabled,
          'download-queue-size': dlQueueSize,
          'seed-queue-enabled': seedQueueEnabled,
          'seed-queue-size': seedQueueSize,
          'queue-stalled-enabled': queueStalledEnabled,
          'queue-stalled-minutes': queueStalledMinutes,
          'blocklist-enabled': blocklistEnabled,
          'blocklist-url': blocklistURL,
          'encryption': encryption
        });
        closeModal('modal-settings');
        await refreshData();
      } catch (err) {
        alert(err.message);
      }
    });

    // Search Modal & Torrent Finder
    const searchInput = document.getElementById('indexer-search-input');
    const searchSpinner = document.getElementById('search-spinner');
    const searchResultsList = document.getElementById('search-results-list');
    const searchEmptyState = document.getElementById('search-empty-state');
    let searchResults = [];
    let searchSortKey = 'seeders';
    let searchSortDir = 'desc';

    const updateSearchSortHeaders = () => {
      document.querySelectorAll('.search-results-table th[data-search-sort]').forEach(th => {
        const indicator = th.querySelector('.sort-indicator');
        if (th.dataset.searchSort === searchSortKey) {
          th.classList.add('sort-active');
          if (indicator) indicator.textContent = searchSortDir === 'asc' ? '▲' : '▼';
        } else {
          th.classList.remove('sort-active');
          if (indicator) indicator.textContent = '↕';
        }
      });
    };

    const renderSearchResults = () => {
      if (searchResults.length === 0) {
        searchResultsList.innerHTML = '';
        return;
      }

      const dir = searchSortDir === 'asc' ? 1 : -1;
      const sorted = [...searchResults].sort((a, b) => {
        let cmp = 0;
        switch (searchSortKey) {
          case 'name':
            cmp = (a.name || '').localeCompare(b.name || '', undefined, { sensitivity: 'base' });
            break;
          case 'category':
            cmp = (a.category || '').localeCompare(b.category || '', undefined, { sensitivity: 'base' });
            break;
          case 'size':
            cmp = (a.size || 0) - (b.size || 0);
            break;
          case 'seeders':
            cmp = (a.seeders || 0) - (b.seeders || 0);
            break;
          case 'leechers':
            cmp = (a.leechers || 0) - (b.leechers || 0);
            break;
        }
        if (cmp !== 0) return cmp * dir;
        return (b.seeders || 0) - (a.seeders || 0);
      });

      searchResultsList.innerHTML = sorted.map((r, i) => `
        <tr>
          <td>
            <div class="torrent-title" title="${escapeHtml(r.name)}">${escapeHtml(r.name)}</div>
          </td>
          <td><span class="category-tag">${escapeHtml(r.category || 'General')}</span></td>
          <td>${formatBytes(r.size)}</td>
          <td class="seeders-count">${r.seeders || 0}</td>
          <td class="leechers-count">${r.leechers || 0}</td>
          <td style="text-align: right;">
            <button class="btn btn-sm btn-primary btn-add-search-result" data-index="${i}">➕ Download</button>
          </td>
        </tr>
      `).join('');

      searchResultsList.querySelectorAll('.btn-add-search-result').forEach(btn => {
        btn.addEventListener('click', async (e) => {
          const idx = parseInt(e.target.dataset.index, 10);
          const item = sorted[idx];
          if (!item || !item.magnetLink) return;

          e.target.textContent = 'Adding...';
          e.target.disabled = true;

          try {
            await rpcCall('torrent-add', { filename: item.magnetLink });
            e.target.textContent = '✓ Added';
            e.target.classList.remove('btn-primary');
            e.target.classList.add('btn-secondary');
            await refreshData();
          } catch (err) {
            alert('Error adding torrent: ' + err.message);
            e.target.textContent = '➕ Download';
            e.target.disabled = false;
          }
        });
      });
    };

    const searchDefaultDesc = new Set(['size', 'seeders', 'leechers']);
    document.querySelectorAll('.search-results-table th[data-search-sort]').forEach(th => {
      th.addEventListener('click', () => {
        const key = th.dataset.searchSort;
        if (searchSortKey === key) {
          searchSortDir = searchSortDir === 'asc' ? 'desc' : 'asc';
        } else {
          searchSortKey = key;
          searchSortDir = searchDefaultDesc.has(key) ? 'desc' : 'asc';
        }
        updateSearchSortHeaders();
        renderSearchResults();
      });
    });

    document.getElementById('btn-search-torrent').addEventListener('click', () => {
      openModal('modal-search');
      searchInput.focus();
    });

    const executeSearch = async () => {
      const q = searchInput.value.trim();
      if (!q) return;

      searchSpinner.classList.remove('hidden');
      searchResultsList.innerHTML = '';
      searchEmptyState.style.display = 'none';

      try {
        const data = await rpcCall('torrent-search', { query: q });
        searchResults = data.results || [];
        searchSpinner.classList.add('hidden');

        if (searchResults.length === 0) {
          searchEmptyState.innerHTML = '<p>No torrents found matching your query.</p>';
          searchEmptyState.style.display = 'flex';
          return;
        }

        updateSearchSortHeaders();
        renderSearchResults();
      } catch (err) {
        searchSpinner.classList.add('hidden');
        searchEmptyState.innerHTML = `<p style="color: var(--accent-danger);">Error querying indexer: ${escapeHtml(err.message)}</p>`;
        searchEmptyState.style.display = 'flex';
      }
    };

    document.getElementById('btn-execute-search').addEventListener('click', executeSearch);
    searchInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') executeSearch();
    });

    // Close modals
    document.querySelectorAll('[data-close]').forEach(btn => {
      btn.addEventListener('click', () => {
        closeModal(btn.dataset.close);
      });
    });
  }

  function openModal(id) {
    document.getElementById(id).classList.remove('hidden');
  }

  function closeModal(id) {
    document.getElementById(id).classList.add('hidden');
  }

  // Start polling
  setupEvents();
  refreshData();
  setInterval(refreshData, 2000);
})();
