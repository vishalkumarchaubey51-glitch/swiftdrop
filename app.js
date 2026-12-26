(() => {
  'use strict';

  /* ==========================================================================
     SwiftDrop — High-Speed Raw-Binary WebRTC P2P File Transfer Engine (v4)
     Adaptive 6x/4x Parallel Lanes · Auto Max Chunks · Retry · Created by Omkar Sharma
     ========================================================================== */

  const IS_MOBILE = /Android|iPhone|iPad|iPod|Mobile/i.test(navigator.userAgent || '');
  const PEER_PREFIX = 'swiftdrop-v1-';
  const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // no 0,O,1,I,L
  const READ_BLOCK_SIZE = IS_MOBILE ? 1024 * 1024 : 2 * 1024 * 1024; // 1–2 MB single-lane read block
  const TURBO_LANE_COUNT = IS_MOBILE ? 4 : 6; // 6 parallel lanes desktop / 4 mobile
  const TURBO_STRIPE_SIZE = IS_MOBILE ? 1024 * 1024 : 2 * 1024 * 1024; // 1–2 MB contiguous stripe per lane
  const TURBO_MIN_FILE_SIZE = 1024 * 1024; // Parallel turbo kicks in for >= 1 MB files
  const TURBO_HEADER_BYTES = 8; // uint32 offsetHi + uint32 offsetLo (supports up to ~9 PB)
  // Ultra-safe Chromium SCTP limits + end-to-end receiver ACK sliding window
  // Prevents "RTCDataChannel send queue is full" even on 100 GB+ files & lossy Wi-Fi/4G/5G
  const HIGH_WATER_MARK = 512 * 1024; // 512 KB single-lane buffer
  const LANE_HIGH_WATER_MARK = 512 * 1024; // 512 KB per turbo lane
  const GLOBAL_MAX_BUFFERED = IS_MOBILE ? 2 * 1024 * 1024 : 3 * 1024 * 1024; // <= 3 MB total across all lanes
  const LOW_WATER_THRESHOLD = 128 * 1024; // 128 KB instant wakeup
  const ACK_INTERVAL_BYTES = 512 * 1024; // Receiver ACKs every 512 KB
  const MAX_INFLIGHT_BYTES = IS_MOBILE ? 2 * 1024 * 1024 : 4 * 1024 * 1024; // True end-to-end sliding window
  const DISK_WRITE_FLUSH_BYTES = IS_MOBILE ? 2 * 1024 * 1024 : 4 * 1024 * 1024; // 4 MB coalesced disk writes
  const RECV_THROTTLE_HIGH = 24 * 1024 * 1024; // ask sender to pause briefly if slow disk lags >24 MB
  const RECV_THROTTLE_LOW = 6 * 1024 * 1024;
  const SETTINGS_KEY = 'swiftdrop_settings_v8';
  const HOST_CODE_SESSION_KEY = 'swiftdrop_host_code';
  const PING_INTERVAL_MS = 5000;

  // Trimmed to the 3 fastest globally Anycasted STUN servers (measured 4–29 ms vs 112–141 ms)
  const DEFAULT_STUN_SERVERS = [
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun.cloudflare.com:3478' },
    { urls: 'stun:stun.l.google.com:19302' }
  ];
  const ICE_POOL_SIZE = 4; // Fast pre-gathering without flooding mobile 4G/5G CGNAT port tables
  const CONNECT_TIMEOUT_MS = 18000;
  const ICE_RESTART_AT_MS = 8000;
  const MAX_CONNECT_ATTEMPTS = 2;
  const TURBO_STAGGER_MS = IS_MOBILE ? 240 : 140;
  const TURBO_RELAY_CAP = 2; // Cap parallel lanes over TURN to save quota & avoid 437 errors

  const DEFAULT_SETTINGS = {
    theme: 'light',
    sound: true,
    turboMode: true,
    chunkSize: 0, // 0 = Auto Max (negotiates up to 256 KB with peer)
    preferDisk: true,
    autoAccept: false,
    forceRelay: false,
    publicBaseUrl: '',
    turnUrl: '',
    turnUser: '',
    turnPass: ''
  };

  const hasDiskStreamAPI = typeof window.showSaveFilePicker === 'function' && window.isSecureContext;

  /* --------------------------------------------------------------------------
     State
     -------------------------------------------------------------------------- */
  const state = {
    settings: loadSettings(),
    peer: null,
    conn: null,
    myRoomCode: '',
    activeRoomCode: '',
    mode: 'host',
    isConnected: false,
    isInitiator: false,
    turboLanes: [], // PeerJS DataConnection[] indexed by lane
    pendingTurboLanes: [], // Buffered early turbo lane connections before handleOpen finishes
    peerSupportsTurbo: true,
    peerMaxMessageSize: 65536,
    activeRouteType: 'detecting', // 'lan' | 'direct' | 'relay' | 'detecting'
    negotiatedChunkSize: 65536,
    pendingBlobCount: 0,
    incomingChain: Promise.resolve(),
    preQueue: [], // { file: File, relPath: string }[]
    transfers: new Map(),
    sendQueue: [],
    activeSendId: null,
    activeRecvId: null,
    isSendingLoopRunning: false,
    totalBytesShared: 0,
    peakSpeedBps: 0,
    statsTimer: null,
    uiSpeedTimer: null,
    pingTimer: null,
    wakeLock: null,
    notesCount: 0,
    dragDepth: 0,
    audioCtx: null,
    speedTracker: {
      window: []
    }
  };

  /* --------------------------------------------------------------------------
     DOM References
     -------------------------------------------------------------------------- */
  const $ = (id) => document.getElementById(id);

  const el = {
    metaThemeColor: $('metaThemeColor'),
    dropOverlay: $('dropOverlay'),
    globalStatus: $('globalStatus'),
    globalStatusText: $('globalStatusText'),
    soundToggleBtn: $('soundToggleBtn'),
    soundIconOn: $('soundIconOn'),
    soundIconOff: $('soundIconOff'),
    themeToggleBtn: $('themeToggleBtn'),
    themeIconSun: $('themeIconSun'),
    themeIconMoon: $('themeIconMoon'),
    diskModeBadge: $('diskModeBadge'),
    heroSection: $('heroSection'),
    featuresStrip: $('featuresStrip'),
    connectPanel: $('connectPanel'),
    workspacePanel: $('workspacePanel'),
    tabHost: $('tabHost'),
    tabJoin: $('tabJoin'),
    hostView: $('hostView'),
    joinView: $('joinView'),
    myRoomCode: $('myRoomCode'),
    copyCodeBtn: $('copyCodeBtn'),
    regenCodeBtn: $('regenCodeBtn'),
    linkTypeBadge: $('linkTypeBadge'),
    shareLinkPreview: $('shareLinkPreview'),
    copyLinkBtn: $('copyLinkBtn'),
    localLinkNotice: $('localLinkNotice'),
    openPublicGuideInline: $('openPublicGuideInline'),
    whatsappShareBtn: $('whatsappShareBtn'),
    telegramShareBtn: $('telegramShareBtn'),
    copyInviteBtn: $('copyInviteBtn'),
    nativeShareBtn: $('nativeShareBtn'),
    hostHelperText: $('hostHelperText'),
    qrContainer: $('qrContainer'),
    qrCaption: $('qrCaption'),
    preQueueDropzone: $('preQueueDropzone'),
    preQueueInput: $('preQueueInput'),
    preQueueFolderInput: $('preQueueFolderInput'),
    preQueueFolderBtn: $('preQueueFolderBtn'),
    preQueueLabel: $('preQueueLabel'),
    preQueueList: $('preQueueList'),
    joinForm: $('joinForm'),
    joinCodeInput: $('joinCodeInput'),
    connectBtn: $('connectBtn'),
    joinStage: $('joinStage'),
    joinStageText: $('joinStageText'),
    joinError: $('joinError'),
    joinErrorText: $('joinErrorText'),
    retryConnectBtn: $('retryConnectBtn'),
    openTurnSetupBtn: $('openTurnSetupBtn'),
    activeRoomLabel: $('activeRoomLabel'),
    routeBadge: $('routeBadge'),
    turboBadge: $('turboBadge'),
    latencyBadge: $('latencyBadge'),
    peerProtoInfo: $('peerProtoInfo'),
    wakeSep: $('wakeSep'),
    wakeBadge: $('wakeBadge'),
    workspaceCopyLinkBtn: $('workspaceCopyLinkBtn'),
    disconnectBtn: $('disconnectBtn'),
    statSpeed: $('statSpeed'),
    statSpeedBits: $('statSpeedBits'),
    statPeak: $('statPeak'),
    statPeakBits: $('statPeakBits'),
    statTotal: $('statTotal'),
    statLaneInfo: $('statLaneInfo'),
    statEta: $('statEta'),
    statModeInfo: $('statModeInfo'),
    overallProgressCard: $('overallProgressCard'),
    overallLabel: $('overallLabel'),
    overallPct: $('overallPct'),
    overallProgressFill: $('overallProgressFill'),
    dropzone: $('dropzone'),
    fileInput: $('fileInput'),
    folderInput: $('folderInput'),
    pickFilesBtn: $('pickFilesBtn'),
    pickFolderBtn: $('pickFolderBtn'),
    autoAcceptQuick: $('autoAcceptQuick'),
    transferCount: $('transferCount'),
    clearDoneBtn: $('clearDoneBtn'),
    queueEmpty: $('queueEmpty'),
    transferList: $('transferList'),
    noteCount: $('noteCount'),
    clearNotesBtn: $('clearNotesBtn'),
    noteForm: $('noteForm'),
    noteInput: $('noteInput'),
    noteList: $('noteList'),
    noteEmpty: $('noteEmpty'),
    openSettingsBtn: $('openSettingsBtn'),
    openHelpBtn: $('openHelpBtn'),
    settingsModal: $('settingsModal'),
    helpModal: $('helpModal'),
    publicBaseUrlInput: $('publicBaseUrlInput'),
    chunkSizeSelect: $('chunkSizeSelect'),
    turboModeToggle: $('turboModeToggle'),
    preferDiskToggle: $('preferDiskToggle'),
    autoAcceptSetting: $('autoAcceptSetting'),
    soundSettingToggle: $('soundSettingToggle'),
    turnUrlInput: $('turnUrlInput'),
    turnUserInput: $('turnUserInput'),
    turnPassInput: $('turnPassInput'),
    turnJsonInput: $('turnJsonInput'),
    forceRelayToggle: $('forceRelayToggle'),
    runDiagBtn: $('runDiagBtn'),
    diagResultBox: $('diagResultBox'),
    resetSettingsBtn: $('resetSettingsBtn'),
    saveSettingsBtn: $('saveSettingsBtn'),
    tunnelCmd: $('tunnelCmd'),
    copyTunnelCmdBtn: $('copyTunnelCmdBtn'),
    quickBaseUrlInput: $('quickBaseUrlInput'),
    applyQuickBaseUrlBtn: $('applyQuickBaseUrlBtn'),
    toastContainer: $('toastContainer')
  };

  /* --------------------------------------------------------------------------
     Theme & Sound
     -------------------------------------------------------------------------- */
  function applyTheme(theme) {
    const t = theme === 'dark' ? 'dark' : 'light';
    document.documentElement.setAttribute('data-theme', t);
    state.settings.theme = t;
    el.themeIconSun.hidden = t !== 'dark';
    el.themeIconMoon.hidden = t === 'dark';
    if (el.metaThemeColor) {
      el.metaThemeColor.setAttribute('content', t === 'dark' ? '#070a0f' : '#f4f7fb');
    }
    saveSettingsToStorage();
  }

  function applySoundUI() {
    const on = Boolean(state.settings.sound);
    el.soundToggleBtn.setAttribute('aria-pressed', String(on));
    el.soundIconOn.hidden = !on;
    el.soundIconOff.hidden = on;
    el.soundSettingToggle.checked = on;
  }

  function playChime(kind = 'done') {
    if (!state.settings.sound) return;
    try {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      if (!AudioCtx) return;
      if (!state.audioCtx) state.audioCtx = new AudioCtx();
      const ctx = state.audioCtx;
      if (ctx.state === 'suspended') ctx.resume();

      const now = ctx.currentTime;
      const freqs = kind === 'connected' ? [523.25, 659.25] : kind === 'note' ? [587.33] : [523.25, 659.25, 783.99];
      freqs.forEach((f, idx) => {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = 'sine';
        osc.frequency.setValueAtTime(f, now + idx * 0.08);
        gain.gain.setValueAtTime(0.001, now + idx * 0.08);
        gain.gain.exponentialRampToValueAtTime(0.06, now + idx * 0.08 + 0.02);
        gain.gain.exponentialRampToValueAtTime(0.0001, now + idx * 0.08 + 0.28);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(now + idx * 0.08);
        osc.stop(now + idx * 0.08 + 0.3);
      });
    } catch {
      /* ignore autoplay blocks */
    }
  }

  /* --------------------------------------------------------------------------
     Utilities
     -------------------------------------------------------------------------- */
  function loadSettings() {
    try {
      const raw = localStorage.getItem(SETTINGS_KEY);
      if (!raw) return { ...DEFAULT_SETTINGS };
      return { ...DEFAULT_SETTINGS, ...JSON.parse(raw) };
    } catch {
      return { ...DEFAULT_SETTINGS };
    }
  }

  function saveSettingsToStorage() {
    try {
      localStorage.setItem(SETTINGS_KEY, JSON.stringify(state.settings));
    } catch {
      /* ignore */
    }
  }

  function generateRoomCode(length = 6) {
    const arr = new Uint8Array(length);
    if (window.crypto && crypto.getRandomValues) {
      crypto.getRandomValues(arr);
    } else {
      for (let i = 0; i < length; i++) arr[i] = Math.floor(Math.random() * 256);
    }
    let code = '';
    for (let i = 0; i < length; i++) {
      code += CODE_ALPHABET[arr[i] % CODE_ALPHABET.length];
    }
    return code;
  }

  function extractRoomCode(input) {
    const raw = (input || '').trim();
    if (!raw) return '';
    // Support pasting full URLs: ?room=ABC123, ?r=ABC123, or #ABC123
    try {
      if (raw.includes('://') || raw.includes('?') || raw.includes('#')) {
        const url = new URL(raw, window.location.origin);
        const param = url.searchParams.get('room') || url.searchParams.get('r');
        if (param) return normalizeRoomCode(param);
        if (url.hash) {
          const hashCode = normalizeRoomCode(url.hash.replace(/^#/, ''));
          if (hashCode.length >= 4) return hashCode;
        }
      }
    } catch {
      /* fallback */
    }
    return normalizeRoomCode(raw);
  }

  function normalizeRoomCode(input) {
    return (input || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 12);
  }

  function uid() {
    if (window.crypto && crypto.randomUUID) return crypto.randomUUID();
    return 't_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 9);
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function linkifyEscaped(text) {
    const escaped = escapeHtml(text);
    return escaped.replace(
      /(https?:\/\/[^\s<]+)/gi,
      (url) => `<a href="${url}" target="_blank" rel="noopener noreferrer">${url}</a>`
    );
  }

  function getFileIcon(name = '') {
    const ext = (name.split('.').pop() || '').toLowerCase();
    if (['mp4', 'mkv', 'mov', 'avi', 'webm', 'm4v'].includes(ext)) return '🎬';
    if (['mp3', 'wav', 'flac', 'aac', 'ogg', 'm4a'].includes(ext)) return '🎵';
    if (['png', 'jpg', 'jpeg', 'webp', 'gif', 'svg', 'bmp', 'heic'].includes(ext)) return '🖼️';
    if (['zip', 'rar', '7z', 'tar', 'gz', 'bz2'].includes(ext)) return '📦';
    if (ext === 'pdf') return '📕';
    if (['doc', 'docx', 'txt', 'md', 'rtf'].includes(ext)) return '📝';
    if (['xls', 'xlsx', 'csv'].includes(ext)) return '📊';
    if (['ppt', 'pptx'].includes(ext)) return '📽️';
    if (['apk', 'exe', 'msi', 'dmg', 'iso'].includes(ext)) return '⚙️';
    if (['js', 'ts', 'py', 'html', 'css', 'json', 'java', 'cpp', 'go', 'rs'].includes(ext)) return '💻';
    return '📄';
  }

  function formatBytes(bytes) {
    if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
    const val = bytes / Math.pow(1024, i);
    return `${val >= 100 || i === 0 ? val.toFixed(0) : val >= 10 ? val.toFixed(1) : val.toFixed(2)} ${units[i]}`;
  }

  function formatSpeed(bps) {
    if (!Number.isFinite(bps) || bps <= 0) return '0.0 MB/s';
    if (bps >= 1024 * 1024 * 1024) return `${(bps / (1024 * 1024 * 1024)).toFixed(2)} GB/s`;
    if (bps >= 1024 * 1024) return `${(bps / (1024 * 1024)).toFixed(1)} MB/s`;
    if (bps >= 1024) return `${(bps / 1024).toFixed(0)} KB/s`;
    return `${Math.round(bps)} B/s`;
  }

  function formatBitrate(bps) {
    const bitsPerSec = (Number.isFinite(bps) && bps > 0 ? bps : 0) * 8;
    if (bitsPerSec >= 1e9) return `${(bitsPerSec / 1e9).toFixed(2)} Gbps`;
    if (bitsPerSec >= 1e6) return `${(bitsPerSec / 1e6).toFixed(1)} Mbps`;
    if (bitsPerSec >= 1e3) return `${(bitsPerSec / 1e3).toFixed(0)} Kbps`;
    return '0.0 Mbps';
  }

  function formatEta(seconds) {
    if (!Number.isFinite(seconds) || seconds <= 0) return '--';
    if (seconds < 1) return '<1s';
    const s = Math.round(seconds);
    if (s < 60) return `${s}s`;
    const m = Math.floor(s / 60);
    const remS = s % 60;
    if (m < 60) return `${m}m ${remS}s`;
    const h = Math.floor(m / 60);
    const remM = m % 60;
    return `${h}h ${remM}m`;
  }

  function isLocalHostUrl(urlStr) {
    try {
      const u = new URL(urlStr);
      const h = u.hostname.toLowerCase();
      return (
        u.protocol === 'file:' ||
        h === 'localhost' ||
        h === '127.0.0.1' ||
        h === '[::1]' ||
        /^192\.168\./.test(h) ||
        /^10\./.test(h) ||
        /^172\.(1[6-9]|2\d|3[01])\./.test(h)
      );
    } catch {
      return true;
    }
  }

  function normalizePublicBaseUrl(raw) {
    const trimmed = (raw || '').trim();
    if (!trimmed) return '';
    try {
      const withProto = /^https?:\/\//i.test(trimmed) ? trimmed : `https://${trimmed}`;
      const u = new URL(withProto);
      u.search = '';
      u.hash = '';
      return u.toString().replace(/\/+$/, '');
    } catch {
      return '';
    }
  }

  function buildShareUrl(code) {
    const customBase = normalizePublicBaseUrl(state.settings.publicBaseUrl);
    if (customBase) {
      return `${customBase}/?room=${encodeURIComponent(code)}`;
    }
    const url = new URL(window.location.href);
    url.searchParams.set('room', code);
    url.hash = '';
    return url.toString();
  }

  function buildInviteMessage(code) {
    const link = buildShareUrl(code);
    return `SwiftDrop File Share\nJoin my room to send/receive files at full speed:\n${link}\nRoom Code: ${code}`;
  }

  function refreshShareLinkUI(code = state.myRoomCode) {
    if (!code) return;
    const shareUrl = buildShareUrl(code);
    const isLocal = isLocalHostUrl(shareUrl);
    const invite = buildInviteMessage(code);

    el.shareLinkPreview.value = shareUrl;
    el.linkTypeBadge.dataset.kind = isLocal ? 'local' : 'public';
    el.linkTypeBadge.textContent = isLocal ? 'LOCAL' : 'PUBLIC';
    el.localLinkNotice.hidden = !isLocal;
    el.qrCaption.textContent = isLocal ? 'Local QR (set public URL for phones)' : 'Scan to join room';

    el.whatsappShareBtn.href = `https://wa.me/?text=${encodeURIComponent(invite)}`;
    el.telegramShareBtn.href = `https://t.me/share/url?url=${encodeURIComponent(shareUrl)}&text=${encodeURIComponent(`Join my SwiftDrop room (Code: ${code})`)}`;

    renderQr(shareUrl);
  }

  function toast(message, type = 'info', duration = 3000) {
    const node = document.createElement('div');
    node.className = 'toast';
    node.dataset.type = type;
    node.textContent = message;
    el.toastContainer.appendChild(node);
    setTimeout(() => {
      node.style.opacity = '0';
      node.style.transform = 'translateY(8px)';
      node.style.transition = 'opacity 0.2s, transform 0.2s';
      setTimeout(() => node.remove(), 220);
    }, duration);
  }

  async function copyText(text) {
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
        return true;
      }
    } catch {
      /* fallback below */
    }
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    let ok = false;
    try {
      ok = document.execCommand('copy');
    } catch {
      ok = false;
    }
    ta.remove();
    return ok;
  }

  function setStatus(kind, label) {
    el.globalStatus.dataset.state = kind;
    el.globalStatusText.textContent = label;
  }

  function setJoinStage(msg) {
    if (!msg) {
      el.joinStage.hidden = true;
      el.joinStageText.textContent = '';
    } else {
      el.joinStage.hidden = false;
      el.joinStageText.textContent = msg;
    }
  }

  function setJoinError(msg) {
    if (!msg) {
      el.joinError.hidden = true;
      el.joinErrorText.textContent = '';
    } else {
      setJoinStage('');
      el.joinError.hidden = false;
      el.joinErrorText.textContent = msg;
    }
  }

  function parseTurnJsonSnippet(raw) {
    const text = (raw || '').trim();
    if (!text) return null;
    try {
      const parsed = JSON.parse(text);
      const list = Array.isArray(parsed)
        ? parsed
        : Array.isArray(parsed?.iceServers)
          ? parsed.iceServers
          : [parsed];
      const turnEntry = list.find((s) => {
        const u = Array.isArray(s?.urls) ? s.urls.join(',') : String(s?.urls || '');
        return /turns?:/i.test(u);
      });
      if (!turnEntry) return null;
      const urls = Array.isArray(turnEntry.urls) ? turnEntry.urls.join(', ') : String(turnEntry.urls || '');
      return {
        turnUrl: urls,
        turnUser: String(turnEntry.username || ''),
        turnPass: String(turnEntry.credential || '')
      };
    } catch {
      return null;
    }
  }

  /* --------------------------------------------------------------------------
     Recursive Folder Drop Helper
     -------------------------------------------------------------------------- */
  async function extractFilesFromDataTransfer(dt) {
    const items = dt?.items;
    if (items && items.length && typeof items[0].webkitGetAsEntry === 'function') {
      const results = [];
      const entries = [];
      for (let i = 0; i < items.length; i++) {
        const entry = items[i].webkitGetAsEntry();
        if (entry) entries.push(entry);
      }
      if (entries.length) {
        for (const entry of entries) {
          await walkEntry(entry, '', results);
        }
        return results;
      }
    }
    return Array.from(dt?.files || []).map((file) => ({
      file,
      relPath: file.webkitRelativePath || file.name
    }));
  }

  function walkEntry(entry, prefix, out) {
    return new Promise((resolve) => {
      if (entry.isFile) {
        entry.file(
          (file) => {
            out.push({ file, relPath: prefix ? `${prefix}/${file.name}` : file.name });
            resolve();
          },
          () => resolve()
        );
      } else if (entry.isDirectory) {
        const reader = entry.createReader();
        const nextPrefix = prefix ? `${prefix}/${entry.name}` : entry.name;
        const readBatch = () => {
          reader.readEntries(
            async (batch) => {
              if (!batch.length) return resolve();
              for (const child of batch) {
                await walkEntry(child, nextPrefix, out);
              }
              readBatch();
            },
            () => resolve()
          );
        };
        readBatch();
      } else {
        resolve();
      }
    });
  }

  /* --------------------------------------------------------------------------
     Wake Lock
     -------------------------------------------------------------------------- */
  async function updateWakeLock() {
    const hasActive = hasActiveTransfers();
    if (hasActive && 'wakeLock' in navigator && !state.wakeLock) {
      try {
        state.wakeLock = await navigator.wakeLock.request('screen');
        state.wakeLock.addEventListener('release', () => {
          state.wakeLock = null;
          el.wakeBadge.hidden = true;
          el.wakeSep.hidden = true;
        });
        el.wakeBadge.hidden = false;
        el.wakeSep.hidden = false;
      } catch {
        /* ignore */
      }
    } else if (!hasActive && state.wakeLock) {
      try {
        await state.wakeLock.release();
      } catch {
        /* ignore */
      }
      state.wakeLock = null;
      el.wakeBadge.hidden = true;
      el.wakeSep.hidden = true;
    }
  }

  function hasActiveTransfers() {
    for (const t of state.transfers.values()) {
      if (t.status === 'transferring' || t.status === 'awaiting-accept' || t.status === 'queued') {
        return true;
      }
    }
    return false;
  }

  /* --------------------------------------------------------------------------
     ICE / PeerJS Setup
     -------------------------------------------------------------------------- */
  function buildIceServers() {
    const servers = [...DEFAULT_STUN_SERVERS];
    const turnUrl = (state.settings.turnUrl || '').trim();
    if (turnUrl) {
      const entry = { urls: turnUrl.split(',').map((s) => s.trim()).filter(Boolean) };
      if (state.settings.turnUser) entry.username = state.settings.turnUser.trim();
      if (state.settings.turnPass) entry.credential = state.settings.turnPass;
      servers.push(entry);
    }
    return servers;
  }

  function resolveChunkSize(localMax, peerMax) {
    const safeCap = Math.max(16384, Math.min(localMax || 65536, peerMax || 65536, 262144));
    const pref = Number(state.settings.chunkSize) || 0;
    // Default Auto Safe = 64 KB (zero SCTP fragmentation / zero send-queue overflow across all files)
    if (pref === 0) return Math.min(65536, safeCap);
    return Math.max(16384, Math.min(pref, safeCap));
  }

  function wakePausedWaiters(t) {
    if (!t || !Array.isArray(t.resumeResolvers) || t.resumeResolvers.length === 0) return;
    const list = t.resumeResolvers;
    t.resumeResolvers = [];
    for (let i = 0; i < list.length; i++) list[i]();
  }

  function waitWhilePaused(t) {
    if ((!t.paused && !t.throttled) || t.cancelled || !state.isConnected) return Promise.resolve();
    if (!Array.isArray(t.resumeResolvers)) t.resumeResolvers = [];
    return new Promise((resolve) => t.resumeResolvers.push(resolve));
  }

  function closeTurboLanes() {
    for (const ch of state.turboLanes) {
      try {
        if (typeof ch.close === 'function') ch.close();
      } catch {
        /* ignore */
      }
    }
    state.turboLanes = [];
    state.pendingTurboLanes = [];
    updateTurboBadge();
  }

  function getOpenTurboLanes() {
    return state.turboLanes.filter((ch) => {
      if (!ch) return false;
      if (ch.dataChannel) return ch.open && ch.dataChannel.readyState === 'open';
      return ch.readyState === 'open';
    });
  }

  function getLaneDataChannel(lane) {
    return lane?.dataChannel || lane;
  }

  function updateTurboBadge() {
    if (!el.turboBadge) return;
    const openCount = getOpenTurboLanes().length;
    const active = state.settings.turboMode && state.peerSupportsTurbo && openCount >= 2;
    el.turboBadge.dataset.turbo = active ? 'on' : 'off';
    el.turboBadge.textContent = active ? `${openCount}× Turbo` : '1× Lane';
    if (el.statLaneInfo) {
      el.statLaneInfo.textContent = active ? `${openCount} lanes · safe stream` : 'Single lane';
    }
    if (el.statModeInfo) {
      el.statModeInfo.textContent = active ? 'Parallel WebRTC' : 'Raw WebRTC';
    }
  }

  function attachTurboLaneConn(laneConn, laneIdx) {
    if (!laneConn) return;
    if (state.turboLanes.includes(laneConn)) return;
    // Deduplicate by lane index if re-offered
    const existingAtIdx = state.turboLanes.find((c) => c._sdLaneIdx === laneIdx);
    if (existingAtIdx) {
      try { existingAtIdx.close(); } catch { /* ignore */ }
      state.turboLanes = state.turboLanes.filter((c) => c !== existingAtIdx);
    }
    laneConn._sdLaneIdx = laneIdx;
    state.turboLanes.push(laneConn);

    const bindRaw = () => {
      const dc = getLaneDataChannel(laneConn);
      if (dc) {
        dc.binaryType = 'arraybuffer';
        dc.bufferedAmountLowThreshold = LOW_WATER_THRESHOLD;
      }
      updateTurboBadge();
    };

    if (laneConn.open) {
      bindRaw();
    } else {
      laneConn.on('open', bindRaw);
    }

    laneConn.on('data', (data) => {
      if (data instanceof ArrayBuffer) {
        handleTurboChunk(data, laneIdx);
      } else if (ArrayBuffer.isView(data)) {
        handleTurboChunk(data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength), laneIdx);
      } else if (typeof Blob !== 'undefined' && data instanceof Blob) {
        state.pendingBlobCount++;
        state.incomingChain = state.incomingChain
          .then(() => data.arrayBuffer())
          .then((buf) => handleTurboChunk(buf, laneIdx))
          .finally(() => {
            state.pendingBlobCount = Math.max(0, state.pendingBlobCount - 1);
          });
      }
    });

    laneConn.on('close', () => updateTurboBadge());
    laneConn.on('error', () => updateTurboBadge());
    updateTurboBadge();
  }

  function hasCustomTurn() {
    return Boolean((state.settings.turnUrl || '').trim());
  }

  function buildRtcConfig(forceRelayOverride = null) {
    const useRelayOnly =
      forceRelayOverride !== null
        ? Boolean(forceRelayOverride) && hasCustomTurn()
        : Boolean(state.settings.forceRelay) && hasCustomTurn();
    return {
      iceServers: buildIceServers(),
      iceCandidatePoolSize: ICE_POOL_SIZE,
      iceTransportPolicy: useRelayOnly ? 'relay' : 'all'
    };
  }

  function saveHostCode(code) {
    try {
      sessionStorage.setItem(HOST_CODE_SESSION_KEY, code);
    } catch {
      /* ignore */
    }
  }

  function getOrCreateHostCode() {
    try {
      const saved = normalizeRoomCode(sessionStorage.getItem(HOST_CODE_SESSION_KEY));
      if (saved && saved.length === 6) return saved;
    } catch {
      /* ignore */
    }
    const fresh = generateRoomCode();
    saveHostCode(fresh);
    return fresh;
  }

  function openInitiatorTurboLanes(roomCode) {
    closeTurboLanes();
    if (!state.peer || state.peer.destroyed) return;
    // Cap parallel lanes when relaying over TURN to protect free TURN quotas & avoid 437 errors
    const targetLanes =
      state.activeRouteType === 'relay' ? Math.min(TURBO_RELAY_CAP, TURBO_LANE_COUNT) : TURBO_LANE_COUNT;
    for (let i = 0; i < targetLanes; i++) {
      setTimeout(() => {
        if (!state.isConnected || !state.peer || state.peer.destroyed) return;
        // Stop opening extra lanes past cap if connection settled on TURN Relay
        if (state.activeRouteType === 'relay' && i >= TURBO_RELAY_CAP) return;
        try {
          const laneConn = state.peer.connect(PEER_PREFIX + roomCode, {
            reliable: true,
            serialization: 'raw',
            metadata: { kind: 'turbo-lane', lane: i, room: roomCode }
          });
          attachTurboLaneConn(laneConn, i);
        } catch {
          /* fallback gracefully to fewer lanes */
        }
      }, i * TURBO_STAGGER_MS + (IS_MOBILE ? 280 : 120));
    }
  }

  function destroyPeer() {
    stopStatsLoop();
    closeTurboLanes();
    if (state.conn) {
      try {
        state.conn.close();
      } catch {
        /* ignore */
      }
      state.conn = null;
    }
    if (state.peer) {
      try {
        state.peer.destroy();
      } catch {
        /* ignore */
      }
      state.peer = null;
    }
    state.isConnected = false;
  }

  function createHostPeer(code) {
    if (typeof window.Peer !== 'function') {
      setStatus('error', 'PeerJS missing');
      toast('Could not load PeerJS library. Check your internet connection.', 'error', 6000);
      return;
    }

    destroyPeer();
    state.myRoomCode = code;
    saveHostCode(code);
    el.myRoomCode.textContent = code;
    refreshShareLinkUI(code);
    setStatus('idle', 'Creating room…');

    const peer = new window.Peer(PEER_PREFIX + code, {
      pingInterval: 5000,
      config: buildRtcConfig(),
      debug: 0
    });
    state.peer = peer;

    peer.on('open', () => {
      if (state.peer !== peer) return;
      setStatus('ready', 'Waiting for peer');
      el.hostHelperText.textContent =
        'Room is live. Keep this tab open and share the code, link, or QR — transfer starts immediately when your peer joins.';
    });

    peer.on('connection', (conn) => {
      // Accept auxiliary parallel turbo lanes belonging to the active session
      if (conn.metadata && conn.metadata.kind === 'turbo-lane') {
        const laneIdx = Number.isFinite(Number(conn.metadata.lane))
          ? Number(conn.metadata.lane)
          : state.turboLanes.length;
        if (state.isConnected) {
          attachTurboLaneConn(conn, laneIdx);
        } else {
          // Buffer early lanes until main connection finishes handleOpen
          state.pendingTurboLanes.push({ conn, laneIdx });
        }
        return;
      }

      if (state.isConnected) {
        conn.on('open', () => {
          try {
            conn.send(JSON.stringify({ type: 'room-busy' }));
          } catch {
            /* ignore */
          }
          setTimeout(() => conn.close(), 150);
        });
        return;
      }
      attachConnection(conn, code, null, false);
    });

    peer.on('error', (err) => {
      if (state.peer !== peer) return;
      if (err.type === 'unavailable-id') {
        createHostPeer(generateRoomCode());
        return;
      }
      setStatus('error', 'Network error');
      toast(friendlyPeerError(err), 'error', 5000);
    });

    peer.on('disconnected', () => {
      if (state.peer !== peer || state.isConnected) return;
      setStatus('idle', 'Reconnecting…');
      try {
        peer.reconnect();
      } catch {
        /* ignore */
      }
    });
  }

  let lastJoinAttemptCode = '';

  function connectToRoom(rawInput, attempt = 1) {
    const code = extractRoomCode(rawInput);
    setJoinError('');

    if (code.length < 4) {
      setJoinStage('');
      setJoinError('Please enter a valid room code or paste a SwiftDrop share link.');
      return;
    }

    if (code === state.myRoomCode && state.mode === 'join' && !state.isConnected && attempt === 1) {
      setJoinError(
        `Code "${code}" belongs to THIS tab's Send room. Open a second tab or another device to join it!`
      );
      return;
    }

    if (typeof window.Peer !== 'function') {
      setJoinStage('');
      setJoinError('PeerJS failed to load. Check your internet connection and reload.');
      return;
    }

    const forceRelayAttempt = attempt >= 2 && hasCustomTurn();
    lastJoinAttemptCode = code;
    el.joinCodeInput.value = code;
    destroyPeer();
    setStatus('idle', attempt > 1 ? `Retrying (${attempt}/${MAX_CONNECT_ATTEMPTS})…` : 'Connecting…');
    setJoinStage(
      forceRelayAttempt
        ? `Retrying via TURN Relay (bypassing firewall)…`
        : attempt > 1
          ? `Retrying connection to ${code} (attempt ${attempt}/${MAX_CONNECT_ATTEMPTS})…`
          : `1/3 Connecting to signaling server…`
    );
    el.connectBtn.disabled = true;
    el.connectBtn.textContent = attempt > 1 ? 'Retrying…' : 'Connecting…';

    const peer = new window.Peer({
      pingInterval: 5000,
      config: buildRtcConfig(forceRelayAttempt ? true : null),
      debug: 0
    });
    state.peer = peer;

    let settled = false;
    let didOpen = false;
    let iceRestarted = false;
    let activeConn = null;

    const failAndMaybeRetry = (msg, allowRetry = true) => {
      if (settled || state.peer !== peer || state.isConnected) return;
      settled = true;
      clearTimeout(timeoutId);
      clearTimeout(iceRestartTimer);
      if (allowRetry && attempt < MAX_CONNECT_ATTEMPTS) {
        setJoinStage(
          hasCustomTurn()
            ? 'Direct route slow — switching to TURN Relay…'
            : 'First attempt stalled — retrying automatically…'
        );
        setTimeout(() => connectToRoom(code, attempt + 1), 450);
        return;
      }
      resetJoinButton();
      setJoinStage('');
      setStatus('error', 'Timed out');
      setJoinError(msg);
    };

    // Mid-flight ICE restart at 8s if direct negotiation is still stuck checking
    const iceRestartTimer = setTimeout(() => {
      if (!didOpen && !settled && activeConn?.peerConnection && typeof activeConn.peerConnection.restartIce === 'function' && !iceRestarted) {
        iceRestarted = true;
        setJoinStage('Direct path slow — refreshing ICE route…');
        try {
          activeConn.peerConnection.restartIce();
        } catch {
          /* ignore */
        }
      }
    }, ICE_RESTART_AT_MS);

    const timeoutId = setTimeout(() => {
      failAndMaybeRetry(
        hasCustomTurn()
          ? `Could not connect to room "${code}" even with TURN. Check sender tab is open and verify TURN credentials in Settings.`
          : `Could not connect to room "${code}". Make sure sender's tab is open & awake. If on different mobile networks (Jio/Airtel 4G/5G), tap "Setup Free TURN (4G/5G)" below.`,
        true
      );
    }, CONNECT_TIMEOUT_MS);

    peer.on('open', () => {
      if (state.peer !== peer || settled) return;
      setJoinStage(`2/3 Finding room ${code}…`);
      const conn = peer.connect(PEER_PREFIX + code, {
        reliable: true,
        serialization: 'raw'
      });
      activeConn = conn;

      // Surface live ICE progress & trigger one fast ICE restart if checking stalls
      conn.on('iceStateChanged', (iceState) => {
        if (state.peer !== peer || didOpen) return;
        if (iceState === 'checking') {
          setJoinStage(forceRelayAttempt ? `3/3 Connecting via TURN Relay…` : `3/3 Negotiating direct P2P route…`);
        } else if (iceState === 'connected' || iceState === 'completed') {
          setJoinStage(`Opening secure encrypted channel…`);
        } else if (iceState === 'failed') {
          if (!iceRestarted && conn.peerConnection && typeof conn.peerConnection.restartIce === 'function') {
            iceRestarted = true;
            setJoinStage(`Direct route blocked — restarting ICE…`);
            try {
              conn.peerConnection.restartIce();
            } catch {
              /* ignore */
            }
          } else {
            failAndMaybeRetry(
              hasCustomTurn()
                ? `Relay connection failed for room "${code}". Run "Test Network & NAT" in Settings to verify your TURN credentials.`
                : `Network firewall/NAT blocked direct P2P for room "${code}". Tap "Setup Free TURN (4G/5G)" below to relay securely over mobile data.`,
              hasCustomTurn() && !forceRelayAttempt
            );
          }
        }
      });

      attachConnection(
        conn,
        code,
        () => {
          didOpen = true;
          settled = true;
          clearTimeout(timeoutId);
          clearTimeout(iceRestartTimer);
          setJoinStage('');
          resetJoinButton();
        },
        true
      );
    });

    peer.on('error', (err) => {
      if (state.peer !== peer) return;
      const retryable = err?.type === 'network' || err?.type === 'server-error' || err?.type === 'socket-error';
      failAndMaybeRetry(friendlyPeerError(err, code), retryable);
    });
  }

  function resetJoinButton() {
    el.connectBtn.disabled = false;
    el.connectBtn.innerHTML =
      '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M5 12h14M13 5l7 7-7 7"/></svg> Connect';
  }

  function friendlyPeerError(err, code = '') {
    switch (err?.type) {
      case 'peer-unavailable':
        return `Room "${code}" not found or sender closed their page.`;
      case 'network':
        return 'Signaling network error. Check your internet connection and try again.';
      case 'server-error':
        return 'Public signaling server is busy right now. Please retry in a few seconds.';
      case 'webrtc':
        return 'WebRTC connection blocked. Try a TURN server in Settings for strict 4G/5G networks.';
      default:
        return err?.message || 'Connection error. Please try again.';
    }
  }

  /* --------------------------------------------------------------------------
     DataChannel Lifecycle & Capability Negotiation
     -------------------------------------------------------------------------- */
  function attachConnection(conn, roomCode, onOpenedCb, isInitiator = false) {
    state.conn = conn;
    state.activeRoomCode = roomCode;
    state.isInitiator = isInitiator;
    state.peerSupportsTurbo = true;

    const handleOpen = () => {
      if (state.conn !== conn) return;
      state.isConnected = true;

      if (conn.dataChannel) {
        conn.dataChannel.binaryType = 'arraybuffer';
        conn.dataChannel.bufferedAmountLowThreshold = LOW_WATER_THRESHOLD;
      }

      // Flush any turbo lanes that arrived slightly before main handleOpen
      if (!isInitiator && state.pendingTurboLanes.length > 0) {
        const buffered = state.pendingTurboLanes;
        state.pendingTurboLanes = [];
        for (const item of buffered) {
          attachTurboLaneConn(item.conn, item.laneIdx);
        }
      }

      // Joiner opens parallel PeerJS DataConnections (full automatic SDP/ICE)
      if (isInitiator) {
        openInitiatorTurboLanes(roomCode);
      }

      if (onOpenedCb) onOpenedCb();

      const localMax = getLocalMaxMessageSize(conn);
      state.negotiatedChunkSize = resolveChunkSize(localMax, localMax);
      el.peerProtoInfo.textContent = `E2E WebRTC · ${Math.round(state.negotiatedChunkSize / 1024)} KB chunks`;
      sendControl({
        type: 'hello',
        maxMessageSize: localMax,
        preferredChunk: state.settings.chunkSize,
        turbo: true,
        lanes: TURBO_LANE_COUNT,
        diskMode: hasDiskStreamAPI && state.settings.preferDisk
      });

      enterWorkspace(roomCode);
      startStatsLoop();
      playChime('connected');
      toast('Connected! Direct P2P link ready.', 'ok');

      if (state.preQueue.length > 0) {
        const items = [...state.preQueue];
        state.preQueue = [];
        renderPreQueue();
        enqueueFileEntries(items);
      }
    };

    if (conn.open) {
      handleOpen();
    } else {
      conn.on('open', handleOpen);
    }

    conn.on('data', handleIncomingData);

    conn.on('close', () => {
      if (state.conn !== conn) return;
      handlePeerDisconnected('Peer disconnected.');
    });

    conn.on('error', () => {
      if (state.conn !== conn) return;
      toast('Connection interrupted.', 'error');
    });
  }

  function getLocalMaxMessageSize(conn) {
    const reported = conn?.peerConnection?.sctp?.maxMessageSize;
    if (Number.isFinite(reported) && reported >= 16384) {
      return Math.min(Math.floor(reported / 1024) * 1024, 262144);
    }
    return 65536;
  }

  function sendControl(payload) {
    const conn = state.conn;
    if (!conn || !conn.open) return false;
    try {
      conn.send(JSON.stringify(payload));
      return true;
    } catch {
      return false;
    }
  }

  function handlePeerDisconnected(reason) {
    state.isConnected = false;
    stopStatsLoop();

    for (const t of state.transfers.values()) {
      if (t.endFallbackTimer) {
        clearTimeout(t.endFallbackTimer);
        t.endFallbackTimer = null;
      }
      if (t.status === 'transferring' || t.status === 'awaiting-accept' || t.status === 'queued' || t.status === 'paused') {
        t.cancelled = true;
        t.status = 'error';
        t.note = 'Disconnected';
        wakePausedWaiters(t);
        if (t.acceptResolver) {
          t.acceptResolver(false);
          t.acceptResolver = null;
        }
        t.turboLaneBuffers?.clear();
        t.turboMemChunks = [];
        closeWritableSafely(t, true);
        renderTransferItem(t);
      }
    }
    state.activeSendId = null;
    state.activeRecvId = null;
    state.sendQueue = [];
    updateOverallProgress();
    updateWakeLock();

    toast(reason, 'error', 4000);
    setStatus('ready', 'Disconnected');
    leaveWorkspace();
    createHostPeer(generateRoomCode());
  }

  /* --------------------------------------------------------------------------
     ICE Route Detection, Heartbeat Ping (RTT), & Speed Telemetry
     -------------------------------------------------------------------------- */
  function startStatsLoop() {
    stopStatsLoop();
    el.routeBadge.dataset.route = 'detecting';
    el.routeBadge.textContent = 'Detecting route…';
    el.latencyBadge.textContent = '-- ms';

    const sendPing = () => {
      if (!state.isConnected) return;
      sendControl({ type: 'ping', ts: performance.now() });
    };

    const inspectRoute = async () => {
      const pc = state.conn?.peerConnection;
      if (!pc) return;
      try {
        const stats = await pc.getStats();
        let activePair = null;
        stats.forEach((report) => {
          if (report.type === 'candidate-pair' && report.state === 'succeeded' && report.nominated) {
            activePair = report;
          }
        });
        if (!activePair) {
          stats.forEach((report) => {
            if (report.type === 'transport' && report.selectedCandidatePairId) {
              activePair = stats.get(report.selectedCandidatePairId);
            }
          });
        }
        if (activePair) {
          const local = stats.get(activePair.localCandidateId);
          const remote = stats.get(activePair.remoteCandidateId);
          const lType = local?.candidateType;
          const rType = remote?.candidateType;
          if (lType === 'relay' || rType === 'relay') {
            state.activeRouteType = 'relay';
            el.routeBadge.dataset.route = 'relay';
            el.routeBadge.textContent = 'TURN Relay';
          } else if (lType === 'host' && rType === 'host') {
            state.activeRouteType = 'lan';
            el.routeBadge.dataset.route = 'lan';
            el.routeBadge.textContent = 'Direct LAN';
          } else {
            state.activeRouteType = 'direct';
            el.routeBadge.dataset.route = 'direct';
            el.routeBadge.textContent = 'Direct P2P';
          }
          if (Number.isFinite(activePair.currentRoundTripTime)) {
            el.latencyBadge.textContent = `${Math.round(activePair.currentRoundTripTime * 1000)} ms`;
          }
        }
      } catch {
        /* ignore */
      }
    };

    inspectRoute();
    sendPing();
    state.statsTimer = setInterval(inspectRoute, 3500);
    state.pingTimer = setInterval(sendPing, PING_INTERVAL_MS);
    state.uiSpeedTimer = setInterval(updateTelemetryUI, 250);
  }

  function stopStatsLoop() {
    if (state.statsTimer) clearInterval(state.statsTimer);
    if (state.pingTimer) clearInterval(state.pingTimer);
    if (state.uiSpeedTimer) clearInterval(state.uiSpeedTimer);
    state.statsTimer = null;
    state.pingTimer = null;
    state.uiSpeedTimer = null;
  }

  function recordBytesTransferred(byteCount) {
    const now = performance.now();
    state.totalBytesShared += byteCount;
    state.speedTracker.window.push({ t: now, bytes: byteCount });
  }

  function getCurrentSpeedBps() {
    const now = performance.now();
    const cutoff = now - 2000;
    const win = state.speedTracker.window;
    while (win.length && win[0].t < cutoff) win.shift();
    if (!win.length) return 0;
    let sum = 0;
    for (let i = 0; i < win.length; i++) sum += win[i].bytes;
    const spanMs = Math.max(250, now - win[0].t);
    return (sum * 1000) / spanMs;
  }

  function updateTelemetryUI() {
    const speed = getCurrentSpeedBps();
    if (speed > state.peakSpeedBps) state.peakSpeedBps = speed;

    el.statSpeed.textContent = formatSpeed(speed);
    el.statSpeedBits.textContent = formatBitrate(speed);
    el.statPeak.textContent = formatSpeed(state.peakSpeedBps);
    el.statPeakBits.textContent = formatBitrate(state.peakSpeedBps);
    el.statTotal.textContent = formatBytes(state.totalBytesShared);

    const activeId = state.activeSendId || state.activeRecvId;
    const active = activeId ? state.transfers.get(activeId) : null;
    if (active && active.status === 'transferring' && speed > 100) {
      const remaining = Math.max(0, active.size - active.transferred);
      const eta = remaining / speed;
      el.statEta.textContent = formatEta(eta);
      active.speedBps = speed;
      active.etaSec = eta;
      renderTransferItem(active);
    } else if (active && active.status === 'transferring') {
      el.statEta.textContent = '…';
    } else {
      el.statEta.textContent = '--';
    }
    updateOverallProgress();
  }

  function updateOverallProgress() {
    const items = Array.from(state.transfers.values()).filter(
      (t) => t.status === 'queued' || t.status === 'awaiting-accept' || t.status === 'transferring' || t.status === 'paused' || t.status === 'done'
    );
    const activeCount = items.filter((t) => t.status !== 'done').length;
    if (items.length < 2 || activeCount === 0) {
      el.overallProgressCard.hidden = true;
      return;
    }
    let totalSize = 0;
    let totalDone = 0;
    for (const t of items) {
      totalSize += t.size;
      totalDone += Math.min(t.transferred, t.size);
    }
    const pct = totalSize > 0 ? Math.min(100, (totalDone / totalSize) * 100) : 0;
    el.overallProgressCard.hidden = false;
    el.overallLabel.textContent = `Overall Queue (${items.length - activeCount}/${items.length} done · ${formatBytes(totalDone)} / ${formatBytes(totalSize)})`;
    el.overallPct.textContent = `${pct.toFixed(0)}%`;
    el.overallProgressFill.style.width = `${pct.toFixed(1)}%`;
  }

  /* --------------------------------------------------------------------------
     Incoming Data Router (Sync ArrayBuffer fast path)
     -------------------------------------------------------------------------- */
  function handleIncomingData(data) {
    if (typeof data === 'string') {
      let msg;
      try {
        msg = JSON.parse(data);
      } catch {
        return;
      }
      if (state.pendingBlobCount > 0 && (msg.type === 'file-end' || msg.type === 'file-start' || msg.type === 'file-cancel')) {
        state.incomingChain = state.incomingChain.then(() => handleControlMessage(msg));
      } else {
        handleControlMessage(msg);
      }
      return;
    }

    if (data instanceof ArrayBuffer) {
      const view = new Uint8Array(data);
      if (state.pendingBlobCount > 0) {
        state.incomingChain = state.incomingChain.then(() => handleIncomingChunk(view));
      } else {
        handleIncomingChunk(view);
      }
    } else if (ArrayBuffer.isView(data)) {
      const view = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
      if (state.pendingBlobCount > 0) {
        state.incomingChain = state.incomingChain.then(() => handleIncomingChunk(view));
      } else {
        handleIncomingChunk(view);
      }
    } else if (typeof Blob !== 'undefined' && data instanceof Blob) {
      state.pendingBlobCount++;
      state.incomingChain = state.incomingChain
        .then(() => data.arrayBuffer())
        .then((buf) => handleIncomingChunk(new Uint8Array(buf)))
        .finally(() => {
          state.pendingBlobCount = Math.max(0, state.pendingBlobCount - 1);
        });
    }
  }

  function handleControlMessage(msg) {
    switch (msg.type) {
      case 'ping':
        sendControl({ type: 'pong', ts: msg.ts });
        break;

      case 'pong':
        if (Number.isFinite(msg.ts)) {
          const rtt = Math.max(0, Math.round(performance.now() - msg.ts));
          el.latencyBadge.textContent = `${rtt} ms`;
        }
        break;

      case 'note':
        addNoteItem(String(msg.text || ''), 'recv', msg.ts);
        playChime('note');
        toast('New note received', 'info', 2500);
        break;

      case 'room-busy':
        setJoinError('This room already has another device connected.');
        handlePeerDisconnected('Room is busy.');
        break;

      case 'hello': {
        const peerMax = Number(msg.maxMessageSize) || 65536;
        const localMax = getLocalMaxMessageSize(state.conn);
        state.peerMaxMessageSize = peerMax;
        state.peerSupportsTurbo = Boolean(msg.turbo);
        state.negotiatedChunkSize = resolveChunkSize(localMax, peerMax);
        el.peerProtoInfo.textContent = `E2E WebRTC · ${Math.round(state.negotiatedChunkSize / 1024)} KB chunks`;
        updateTurboBadge();
        break;
      }

      case 'file-offer': {
        const t = {
          id: msg.id,
          dir: 'recv',
          name: String(msg.name || 'file'),
          relPath: String(msg.relPath || msg.name || 'file'),
          size: Number(msg.size) || 0,
          mime: String(msg.mime || 'application/octet-stream'),
          transferred: 0,
          status: 'awaiting-accept',
          speedBps: 0,
          etaSec: 0,
          storageMode: null,
          writable: null,
          pendingWriteBuffers: [],
          pendingWriteBytes: 0,
          inFlightDiskBytes: 0,
          throttled: false,
          lastAckedSent: 0,
          turboLaneBuffers: new Map(), // laneIdx -> { startOffset, endOffset, chunks[] }
          turboMemChunks: [], // { offset, data }[]
          turboMode: false,
          endReceived: false,
          expectedEndBytes: 0,
          endFallbackTimer: null,
          writeChain: Promise.resolve(),
          memoryChunks: [],
          downloadUrl: null,
          note: ''
        };
        state.transfers.set(t.id, t);
        renderTransferItem(t);
        updateQueueHeader();
        updateOverallProgress();
        updateWakeLock();

        if (state.settings.autoAccept) {
          acceptIncomingTransfer(t.id, 'memory');
        } else {
          toast(`Incoming: ${t.name} (${formatBytes(t.size)})`, 'info', 4000);
        }
        break;
      }

      case 'file-accept': {
        const t = state.transfers.get(msg.id);
        if (!t || t.dir !== 'send' || t.status === 'cancelled') return;
        t.status = 'transferring';
        t.accepted = true;
        if (t.acceptResolver) {
          t.acceptResolver(true);
          t.acceptResolver = null;
        }
        renderTransferItem(t);
        break;
      }

      case 'file-decline': {
        const t = state.transfers.get(msg.id);
        if (!t || t.dir !== 'send') return;
        t.status = 'cancelled';
        t.note = 'Declined by receiver';
        if (t.acceptResolver) {
          t.acceptResolver(false);
          t.acceptResolver = null;
        }
        renderTransferItem(t);
        updateOverallProgress();
        updateWakeLock();
        break;
      }

      case 'file-start': {
        state.activeRecvId = msg.id;
        const t = state.transfers.get(msg.id);
        if (t) {
          t.status = 'transferring';
          t.turboMode = msg.mode === 'turbo';
          t.expectedEndBytes = t.size;
          t.endReceived = false;
          t.startTime = performance.now();
          renderTransferItem(t);
        }
        break;
      }

      case 'file-pause': {
        const t = state.transfers.get(msg.id);
        if (t && t.status !== 'done' && t.status !== 'cancelled') {
          t.paused = true;
          t.status = 'paused';
          t.note = t.dir === 'recv' ? 'Paused by sender' : 'Paused by receiver';
          renderTransferItem(t);
        }
        break;
      }

      case 'file-resume': {
        const t = state.transfers.get(msg.id);
        if (t && t.status === 'paused') {
          t.paused = false;
          t.status = 'transferring';
          t.note = '';
          wakePausedWaiters(t);
          renderTransferItem(t);
        }
        break;
      }

      case 'file-throttle': {
        // Automatic backpressure from receiver's slow HDD/SSD during huge 10 GB–100 GB+ transfers
        const t = state.transfers.get(msg.id);
        if (!t || t.dir !== 'send' || t.cancelled || t.status === 'done') break;
        t.throttled = Boolean(msg.active);
        if (!t.throttled) wakePausedWaiters(t);
        break;
      }

      case 'file-ack': {
        // True end-to-end sliding-window ACK from receiver (prevents SCTP send queue overflow)
        const t = state.transfers.get(msg.id);
        if (!t || t.dir !== 'send' || t.cancelled) break;
        const rcv = Number(msg.received) || 0;
        if (rcv > (t.ackedBytes || 0)) {
          t.ackedBytes = rcv;
          t.ackSupported = true;
          if (t.ackWaiters && t.ackWaiters.length) {
            const list = t.ackWaiters;
            t.ackWaiters = [];
            for (let i = 0; i < list.length; i++) list[i]();
          }
        }
        break;
      }

      case 'file-cancel': {
        const t = state.transfers.get(msg.id);
        if (!t) return;
        t.cancelled = true;
        t.status = 'cancelled';
        t.note = 'Cancelled by peer';
        if (t.acceptResolver) {
          t.acceptResolver(false);
          t.acceptResolver = null;
        }
        wakePausedWaiters(t);
        if (t.endFallbackTimer) {
          clearTimeout(t.endFallbackTimer);
          t.endFallbackTimer = null;
        }
        if (state.activeRecvId === t.id) state.activeRecvId = null;
        t.turboLaneBuffers?.clear();
        t.turboMemChunks = [];
        closeWritableSafely(t, true);
        t.memoryChunks = [];
        renderTransferItem(t);
        updateOverallProgress();
        updateWakeLock();
        break;
      }

      case 'file-end': {
        const t = state.transfers.get(msg.id);
        if (!t || t.cancelled || t.status === 'done') break;
        t.endReceived = true;
        t.expectedEndBytes = Number.isFinite(msg.totalBytes) ? msg.totalBytes : t.size;
        if (!t.turboMode || t.transferred >= t.expectedEndBytes) {
          if (t.endFallbackTimer) {
            clearTimeout(t.endFallbackTimer);
            t.endFallbackTimer = null;
          }
          finalizeIncomingTransfer(msg.id);
        } else {
          // Wait briefly for in-flight parallel turbo lanes to finish arriving
          if (t.endFallbackTimer) clearTimeout(t.endFallbackTimer);
          t.endFallbackTimer = setTimeout(() => {
            t.endFallbackTimer = null;
            if (!t.cancelled && t.status !== 'done') finalizeIncomingTransfer(t.id);
          }, 6000);
        }
        break;
      }

      default:
        break;
    }
  }

  /* --------------------------------------------------------------------------
     Quick Text / Link Notes
     -------------------------------------------------------------------------- */
  function addNoteItem(text, dir, ts = Date.now()) {
    const clean = text.trim();
    if (!clean) return;
    el.noteEmpty.hidden = true;
    state.notesCount++;
    el.noteCount.textContent = String(state.notesCount);
    el.clearNotesBtn.hidden = false;

    const item = document.createElement('div');
    item.className = `note-item ${dir}`;
    const timeStr = new Date(ts).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
    item.innerHTML = `
      <div class="note-text">${linkifyEscaped(clean)}</div>
      <div class="note-foot">
        <span>${dir === 'sent' ? 'You' : 'Peer'} · ${timeStr}</span>
        <button class="note-copy-btn" type="button">Copy</button>
      </div>
    `;
    item.querySelector('.note-copy-btn').addEventListener('click', async () => {
      const ok = await copyText(clean);
      toast(ok ? 'Note copied!' : 'Copy failed.', ok ? 'ok' : 'error');
    });
    el.noteList.prepend(item);
  }

  /* --------------------------------------------------------------------------
     Sending Pipeline
     -------------------------------------------------------------------------- */
  function enqueueFilesToSend(fileList) {
    const entries = Array.from(fileList || [])
      .filter((f) => f && f.name !== undefined)
      .map((file) => ({ file, relPath: file.webkitRelativePath || file.name }));
    enqueueFileEntries(entries);
  }

  function enqueueFileEntries(entries) {
    if (!entries.length) return;

    if (!state.isConnected) {
      state.preQueue.push(...entries);
      renderPreQueue();
      toast(`${entries.length} item${entries.length > 1 ? 's' : ''} queued for connect.`, 'ok');
      return;
    }

    for (const { file, relPath } of entries) {
      const id = uid();
      const t = {
        id,
        dir: 'send',
        file,
        name: file.name,
        relPath: relPath || file.name,
        size: file.size,
        mime: file.type || 'application/octet-stream',
        transferred: 0,
        status: 'queued',
        speedBps: 0,
        etaSec: 0,
        paused: false,
        throttled: false,
        ackedBytes: 0,
        ackSupported: false,
        ackWaiters: [],
        cancelled: false,
        accepted: false,
        acceptResolver: null,
        resumeResolvers: [],
        note: ''
      };
      state.transfers.set(id, t);
      state.sendQueue.push(id);
      renderTransferItem(t);
    }

    updateQueueHeader();
    updateOverallProgress();
    updateWakeLock();
    processSendQueue();
  }

  async function processSendQueue() {
    if (state.isSendingLoopRunning) return;
    state.isSendingLoopRunning = true;

    try {
      while (state.sendQueue.length > 0 && state.isConnected) {
        const id = state.sendQueue.shift();
        const t = state.transfers.get(id);
        if (!t || t.cancelled) continue;

        state.activeSendId = id;
        await sendSingleFile(t);
        state.activeSendId = null;
        updateOverallProgress();
      }
    } finally {
      state.isSendingLoopRunning = false;
      updateWakeLock();
    }
  }

  async function sendSingleFile(t) {
    t.status = 'awaiting-accept';
    t.note = 'Waiting for receiver…';
    renderTransferItem(t);

    const offered = sendControl({
      type: 'file-offer',
      id: t.id,
      name: t.name,
      relPath: t.relPath,
      size: t.size,
      mime: t.mime
    });
    if (!offered) {
      t.status = 'error';
      t.note = 'Connection lost';
      renderTransferItem(t);
      return;
    }

    const accepted = await new Promise((resolve) => {
      if (t.cancelled) return resolve(false);
      t.acceptResolver = resolve;
    });

    if (!accepted || t.cancelled || !state.isConnected) {
      if (t.status !== 'cancelled') {
        t.status = 'cancelled';
        t.note = 'Not accepted';
      }
      renderTransferItem(t);
      return;
    }

    const openLanes = getOpenTurboLanes();
    const useTurbo =
      state.settings.turboMode &&
      state.peerSupportsTurbo &&
      openLanes.length >= 2 &&
      t.size >= TURBO_MIN_FILE_SIZE;

    t.status = 'transferring';
    t.note = useTurbo ? `Turbo ${openLanes.length}× lanes` : '';
    t.startTime = performance.now();
    renderTransferItem(t);
    sendControl({
      type: 'file-start',
      id: t.id,
      mode: useTurbo ? 'turbo' : 'single',
      lanes: useTurbo ? openLanes.length : 1
    });

    const chunkSize = state.negotiatedChunkSize || 65536;

    try {
      if (useTurbo) {
        await sendFileTurboLanes(t, openLanes, chunkSize);
      } else {
        await sendFileSingleLane(t, chunkSize);
      }
      if (t.cancelled || !state.isConnected) return;

      sendControl({ type: 'file-end', id: t.id, totalBytes: t.size });
      const elapsedSec = Math.max(0.05, (performance.now() - t.startTime) / 1000);
      t.avgSpeedBps = t.size / elapsedSec;
      t.status = 'done';
      t.note = `Sent · avg ${formatSpeed(t.avgSpeedBps)} (${formatBitrate(t.avgSpeedBps)})`;
      renderTransferItem(t);
      playChime('done');
      toast(`Sent ${t.name} · avg ${formatSpeed(t.avgSpeedBps)}`, 'ok');
    } catch (err) {
      t.status = 'error';
      t.note = err?.message || 'Send failed';
      renderTransferItem(t);
      sendControl({ type: 'file-cancel', id: t.id });
    }
  }

  function getTotalBufferedBytes(lanes) {
    let sum = 0;
    for (let i = 0; i < lanes.length; i++) {
      const dc = getLaneDataChannel(lanes[i]);
      if (dc && dc.readyState === 'open') sum += dc.bufferedAmount;
    }
    return sum;
  }

  function wakeAckWaiters(t) {
    if (!t || !Array.isArray(t.ackWaiters) || t.ackWaiters.length === 0) return;
    const list = t.ackWaiters;
    t.ackWaiters = [];
    for (let i = 0; i < list.length; i++) list[i]();
  }

  function waitForAckWindow(t) {
    return new Promise((resolve) => {
      if (t.cancelled || !state.isConnected || !t.ackSupported) return resolve();
      if (t.transferred - (t.ackedBytes || 0) < MAX_INFLIGHT_BYTES) return resolve();
      let settled = false;
      const done = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve();
      };
      if (!Array.isArray(t.ackWaiters)) t.ackWaiters = [];
      t.ackWaiters.push(done);
      // Safety wakeup so transfer never stalls even if an ACK packet is delayed
      const timer = setTimeout(done, 150);
    });
  }

  async function safeDataChannelSend(dc, data, t, highWater, allLanes = null) {
    let retries = 0;
    while (true) {
      if (t.cancelled || !state.isConnected || !dc || dc.readyState !== 'open') return false;
      if (t.paused || t.throttled) {
        await waitWhilePaused(t);
        continue;
      }

      // 1) End-to-end ACK sliding window: NEVER let more than 4 MB (2 MB mobile) be unacknowledged
      if (t.ackSupported && t.transferred - (t.ackedBytes || 0) >= MAX_INFLIGHT_BYTES) {
        await waitForAckWindow(t);
        continue;
      }

      // 2) Strict per-lane AND global buffer ceiling (stays way below Chrome's ~16 MB SCTP limit)
      if (dc.bufferedAmount >= highWater) {
        await waitForBufferDrain(dc, LOW_WATER_THRESHOLD, t);
        continue;
      }
      if (allLanes && getTotalBufferedBytes(allLanes) >= GLOBAL_MAX_BUFFERED) {
        await new Promise((r) => setTimeout(r, 15));
        continue;
      }

      try {
        dc.send(data);
        return true;
      } catch (err) {
        const msg = String(err?.message || err || '');
        const isQueueFull =
          /send queue is full|buffer|quota|queue/i.test(msg) ||
          err?.name === 'OperationError' ||
          err?.name === 'TypeError';
        if (isQueueFull && dc.readyState === 'open') {
          // NEVER kill a huge transfer on transient queue-full! Wait smoothly until drained.
          retries++;
          const waitMs = Math.min(200, 20 + retries * 10);
          await waitForBufferDrain(dc, 64 * 1024, t, waitMs);
          if (retries === 5 || retries % 25 === 0) {
            t.note = 'Smoothing speed…';
            renderTransferItem(t);
          }
          continue;
        }
        throw err;
      }
    }
  }

  async function sendFileSingleLane(t, chunkSize) {
    const dc = state.conn?.dataChannel;
    if (!dc) throw new Error('Data channel unavailable');

    let offset = 0;
    let nextReadPromise =
      t.size > 0
        ? t.file.slice(0, Math.min(READ_BLOCK_SIZE, t.size)).arrayBuffer()
        : null;

    while (offset < t.size) {
      if (t.cancelled || !state.isConnected) return;
      if (t.paused || t.throttled) {
        await waitWhilePaused(t);
        if (t.cancelled || !state.isConnected) return;
      }

      const blockEnd = Math.min(offset + READ_BLOCK_SIZE, t.size);
      const blockBuffer = await nextReadPromise;
      nextReadPromise =
        blockEnd < t.size
          ? t.file.slice(blockEnd, Math.min(blockEnd + READ_BLOCK_SIZE, t.size)).arrayBuffer()
          : null;
      const blockView = new Uint8Array(blockBuffer);

      let blockOffset = 0;
      while (blockOffset < blockView.byteLength) {
        if (t.cancelled || !state.isConnected) return;
        const end = Math.min(blockOffset + chunkSize, blockView.byteLength);
        const slice = blockView.subarray(blockOffset, end);

        const ok = await safeDataChannelSend(dc, slice, t, HIGH_WATER_MARK, null);
        if (!ok) return;

        const sentLen = end - blockOffset;
        blockOffset = end;
        offset += sentLen;
        t.transferred = offset;
        recordBytesTransferred(sentLen);
      }
    }

    let drainTries = 0;
    while (dc.readyState === 'open' && dc.bufferedAmount > 0 && drainTries < 1200) {
      if (t.cancelled || !state.isConnected) return;
      await new Promise((r) => setTimeout(r, 20));
      drainTries++;
    }
  }

  async function sendFileTurboLanes(t, lanes, wireChunkSize) {
    const payloadMax = Math.max(16376, wireChunkSize - TURBO_HEADER_BYTES);
    let nextOffset = 0;
    let totalSent = 0;

    const claimStripe = () => {
      if (nextOffset >= t.size) return null;
      const start = nextOffset;
      const end = Math.min(start + TURBO_STRIPE_SIZE, t.size);
      nextOffset = end;
      return { start, end };
    };

    const runLane = async (laneObj) => {
      const dc = getLaneDataChannel(laneObj);
      if (!dc) return;

      let curStripe = claimStripe();
      let curPromise = curStripe ? t.file.slice(curStripe.start, curStripe.end).arrayBuffer() : null;

      while (curStripe) {
        if (t.cancelled || !state.isConnected) return;
        if (t.paused || t.throttled) {
          await waitWhilePaused(t);
          if (t.cancelled || !state.isConnected) return;
        }

        const stripeBuf = await curPromise;
        const stripeStart = curStripe.start;

        curStripe = claimStripe();
        curPromise = curStripe ? t.file.slice(curStripe.start, curStripe.end).arrayBuffer() : null;

        const stripeView = new Uint8Array(stripeBuf);
        let localPos = 0;

        while (localPos < stripeView.byteLength) {
          if (t.cancelled || !state.isConnected) return;
          const end = Math.min(localPos + payloadMax, stripeView.byteLength);
          const payloadLen = end - localPos;
          const absOffset = stripeStart + localPos;

          // Framed packet: [uint32 offsetHi][uint32 offsetLo][payload...]
          const frame = new ArrayBuffer(TURBO_HEADER_BYTES + payloadLen);
          const dv = new DataView(frame);
          dv.setUint32(0, Math.floor(absOffset / 0x100000000), true);
          dv.setUint32(4, absOffset >>> 0, true);
          new Uint8Array(frame, TURBO_HEADER_BYTES).set(stripeView.subarray(localPos, end));

          const ok = await safeDataChannelSend(dc, frame, t, LANE_HIGH_WATER_MARK, lanes);
          if (!ok) return;

          localPos = end;
          totalSent += payloadLen;
          t.transferred = Math.min(totalSent, t.size);
          recordBytesTransferred(payloadLen);
        }
      }
    };

    await Promise.all(lanes.map((laneObj) => runLane(laneObj)));

    let drainTries = 0;
    while (drainTries < 1600) {
      if (t.cancelled || !state.isConnected) return;
      const anyBuffered = lanes.some((laneObj) => {
        const dc = getLaneDataChannel(laneObj);
        return dc && dc.readyState === 'open' && dc.bufferedAmount > 0;
      });
      if (!anyBuffered) break;
      await new Promise((r) => setTimeout(r, 20));
      drainTries++;
    }
  }

  function waitForBufferDrain(dc, targetBytes = LOW_WATER_THRESHOLD, t = null, pollMs = 25) {
    return new Promise((resolve) => {
      if (!dc || dc.readyState !== 'open' || dc.bufferedAmount <= targetBytes || (t && t.cancelled)) {
        return resolve();
      }
      let settled = false;
      const done = () => {
        if (settled) return;
        settled = true;
        dc.removeEventListener('bufferedamountlow', onLow);
        clearInterval(checker);
        clearTimeout(safetyTimer);
        resolve();
      };
      const onLow = () => {
        if (!dc || dc.bufferedAmount <= targetBytes) done();
      };
      dc.addEventListener('bufferedamountlow', onLow);
      const checker = setInterval(() => {
        if (!dc || dc.readyState !== 'open' || dc.bufferedAmount <= targetBytes || (t && t.cancelled) || !state.isConnected) {
          done();
        }
      }, pollMs);
      // Safety ceiling per single wait cycle (caller re-checks bufferedAmount in loop!)
      const safetyTimer = setTimeout(done, 400);
    });
  }

  /* --------------------------------------------------------------------------
     Receiving Pipeline
     -------------------------------------------------------------------------- */
  async function acceptIncomingTransfer(id, requestedMode) {
    const t = state.transfers.get(id);
    if (!t || t.dir !== 'recv' || t.status !== 'awaiting-accept') return;

    const useDisk =
      requestedMode === 'disk' ||
      (requestedMode !== 'memory' && hasDiskStreamAPI && state.settings.preferDisk);

    if (useDisk && hasDiskStreamAPI) {
      try {
        const handle = await window.showSaveFilePicker({ suggestedName: t.name });
        t.writable = await handle.createWritable();
        t.storageMode = 'disk';
        t.note = 'Streaming to disk';
      } catch (err) {
        if (err && err.name === 'AbortError') return;
        t.storageMode = 'memory';
        t.note = 'Saving to browser memory';
      }
    } else {
      t.storageMode = 'memory';
      if (t.size > 1024 * 1024 * 1024) {
        toast('Large file (>1 GB) in memory mode — Chrome/Edge Disk Mode is safer.', 'info', 5000);
      }
      t.note = 'Saving to browser memory';
    }

    t.status = 'transferring';
    renderTransferItem(t);
    sendControl({ type: 'file-accept', id: t.id });
    updateWakeLock();
  }

  function declineIncomingTransfer(id) {
    const t = state.transfers.get(id);
    if (!t) return;
    t.status = 'cancelled';
    t.note = 'Declined';
    sendControl({ type: 'file-decline', id: t.id });
    renderTransferItem(t);
    updateOverallProgress();
    updateWakeLock();
  }

  function maybeSendAck(t) {
    if (!t || t.dir !== 'recv' || t.cancelled) return;
    if (t.transferred - (t.lastAckedSent || 0) >= ACK_INTERVAL_BYTES || t.transferred >= t.size) {
      t.lastAckedSent = t.transferred;
      sendControl({ type: 'file-ack', id: t.id, received: t.transferred });
    }
  }

  function handleTurboChunk(arrayBuffer, laneIdx) {
    const id = state.activeRecvId;
    const t = id ? state.transfers.get(id) : null;
    if (!t || t.cancelled || t.status === 'done') return;
    if (arrayBuffer.byteLength <= TURBO_HEADER_BYTES) return;

    const dv = new DataView(arrayBuffer);
    const offHi = dv.getUint32(0, true);
    const offLo = dv.getUint32(4, true);
    const absOffset = offHi * 0x100000000 + offLo;
    const payload = new Uint8Array(arrayBuffer, TURBO_HEADER_BYTES);
    const len = payload.byteLength;

    t.transferred += len;
    recordBytesTransferred(len);
    maybeSendAck(t);

    if (t.storageMode === 'disk' && t.writable) {
      // Coalesce contiguous chunks per lane for blazing-fast positional disk I/O
      let lb = t.turboLaneBuffers.get(laneIdx);
      if (lb && lb.endOffset !== absOffset) {
        flushSingleTurboLane(t, laneIdx);
        lb = null;
      }
      if (!lb) {
        lb = { startOffset: absOffset, endOffset: absOffset, chunks: [], bytes: 0 };
        t.turboLaneBuffers.set(laneIdx, lb);
      }
      lb.chunks.push(payload);
      lb.endOffset += len;
      lb.bytes += len;
      if (lb.bytes >= DISK_WRITE_FLUSH_BYTES) {
        flushSingleTurboLane(t, laneIdx);
      }
    } else {
      t.turboMemChunks.push({ offset: absOffset, data: payload });
    }

    if (t.endReceived && t.transferred >= t.expectedEndBytes) {
      if (t.endFallbackTimer) {
        clearTimeout(t.endFallbackTimer);
        t.endFallbackTimer = null;
      }
      finalizeIncomingTransfer(t.id);
    }
  }

  function maybeThrottleDiskReceiver(t) {
    if (t.storageMode !== 'disk') return;
    const queued = (t.inFlightDiskBytes || 0);
    if (!t.throttled && queued >= RECV_THROTTLE_HIGH) {
      t.throttled = true;
      sendControl({ type: 'file-throttle', id: t.id, active: true });
    } else if (t.throttled && queued <= RECV_THROTTLE_LOW) {
      t.throttled = false;
      sendControl({ type: 'file-throttle', id: t.id, active: false });
    }
  }

  function flushSingleTurboLane(t, laneIdx) {
    const lb = t.turboLaneBuffers.get(laneIdx);
    if (!t.writable || !lb || lb.chunks.length === 0) return t.writeChain;
    t.turboLaneBuffers.delete(laneIdx);
    const pos = lb.startOffset;
    const writeBytes = lb.bytes;
    const blob = new Blob(lb.chunks);
    t.inFlightDiskBytes = (t.inFlightDiskBytes || 0) + writeBytes;
    maybeThrottleDiskReceiver(t);
    t.writeChain = t.writeChain
      .then(() => t.writable && t.writable.write({ type: 'write', position: pos, data: blob }))
      .catch((err) => {
        t.status = 'error';
        t.note = `Disk write failed: ${err?.message || 'error'}`;
        renderTransferItem(t);
      })
      .finally(() => {
        t.inFlightDiskBytes = Math.max(0, (t.inFlightDiskBytes || 0) - writeBytes);
        maybeThrottleDiskReceiver(t);
      });
    return t.writeChain;
  }

  function flushAllTurboLanes(t) {
    for (const laneIdx of Array.from(t.turboLaneBuffers.keys())) {
      flushSingleTurboLane(t, laneIdx);
    }
    return t.writeChain;
  }

  function handleIncomingChunk(bytes) {
    const id = state.activeRecvId;
    const t = id ? state.transfers.get(id) : null;
    if (!t || t.cancelled || t.status === 'done') return;

    const len = bytes.byteLength;
    t.transferred += len;
    recordBytesTransferred(len);
    maybeSendAck(t);

    if (t.storageMode === 'disk' && t.writable) {
      t.pendingWriteBuffers.push(bytes);
      t.pendingWriteBytes += len;
      if (t.pendingWriteBytes >= DISK_WRITE_FLUSH_BYTES) {
        flushDiskBuffers(t);
      }
    } else {
      t.memoryChunks.push(bytes);
    }
  }

  function flushDiskBuffers(t) {
    if (!t.writable || t.pendingWriteBuffers.length === 0) return t.writeChain;
    const batch = t.pendingWriteBuffers;
    const writeBytes = t.pendingWriteBytes;
    t.pendingWriteBuffers = [];
    t.pendingWriteBytes = 0;

    const blob = new Blob(batch);
    t.inFlightDiskBytes = (t.inFlightDiskBytes || 0) + writeBytes;
    maybeThrottleDiskReceiver(t);
    t.writeChain = t.writeChain
      .then(() => t.writable && t.writable.write(blob))
      .catch((err) => {
        t.status = 'error';
        t.note = `Disk write failed: ${err?.message || 'error'}`;
        renderTransferItem(t);
      })
      .finally(() => {
        t.inFlightDiskBytes = Math.max(0, (t.inFlightDiskBytes || 0) - writeBytes);
        maybeThrottleDiskReceiver(t);
      });
    return t.writeChain;
  }

  async function finalizeIncomingTransfer(id) {
    const t = state.transfers.get(id);
    if (!t || t.cancelled || t.status === 'done') return;
    if (state.activeRecvId === id) state.activeRecvId = null;

    const elapsedSec = Math.max(0.05, (performance.now() - (t.startTime || performance.now())) / 1000);
    t.avgSpeedBps = t.size / elapsedSec;

    if (t.storageMode === 'disk' && t.writable) {
      if (t.turboMode) {
        await flushAllTurboLanes(t);
      } else {
        await flushDiskBuffers(t);
      }
      await closeWritableSafely(t, false);
      const exactMatch = t.transferred === t.size;
      t.status = 'done';
      t.note = `${exactMatch ? 'Saved to disk ✓' : 'Saved (size mismatch)'} · avg ${formatSpeed(t.avgSpeedBps)} (${formatBitrate(t.avgSpeedBps)})`;
      renderTransferItem(t);
      playChime('done');
      toast(`Saved ${t.name} to disk!`, 'ok');
    } else {
      let blob;
      if (t.turboMode && t.turboMemChunks.length > 0) {
        t.turboMemChunks.sort((a, b) => a.offset - b.offset);
        blob = new Blob(
          t.turboMemChunks.map((c) => c.data),
          { type: t.mime }
        );
        t.turboMemChunks = [];
      } else {
        blob = new Blob(t.memoryChunks, { type: t.mime });
        t.memoryChunks = [];
      }
      t.downloadUrl = URL.createObjectURL(blob);
      const exactMatch = t.transferred === t.size;
      t.status = 'done';
      t.note = `${exactMatch ? 'Verified ✓' : 'Received'} · avg ${formatSpeed(t.avgSpeedBps)} (${formatBitrate(t.avgSpeedBps)})`;
      renderTransferItem(t);
      triggerDownload(t.downloadUrl, t.name);
      playChime('done');
      toast(`Received ${t.name}!`, 'ok');
    }
    updateOverallProgress();
    updateWakeLock();
  }

  async function closeWritableSafely(t, abort) {
    if (!t || !t.writable) return;
    const w = t.writable;
    t.writable = null;
    try {
      if (abort && typeof w.abort === 'function') await w.abort();
      else await w.close();
    } catch {
      /* ignore */
    }
  }

  function triggerDownload(url, filename) {
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
  }

  /* --------------------------------------------------------------------------
     Pause / Resume / Cancel
     -------------------------------------------------------------------------- */
  function togglePauseTransfer(id) {
    const t = state.transfers.get(id);
    if (!t || (t.status !== 'transferring' && t.status !== 'paused')) return;
    if (!t.paused) {
      t.paused = true;
      t.status = 'paused';
      t.note = 'Paused';
      sendControl({ type: 'file-pause', id });
    } else {
      t.paused = false;
      t.status = 'transferring';
      t.note = '';
      wakePausedWaiters(t);
      sendControl({ type: 'file-resume', id });
    }
    renderTransferItem(t);
  }

  function retrySendTransfer(id) {
    const t = state.transfers.get(id);
    if (!t || t.dir !== 'send' || !t.file || !state.isConnected) return;
    t.transferred = 0;
    t.paused = false;
    t.throttled = false;
    t.ackedBytes = 0;
    t.ackSupported = false;
    t.ackWaiters = [];
    t.cancelled = false;
    t.accepted = false;
    t.acceptResolver = null;
    t.resumeResolvers = [];
    t.status = 'queued';
    t.note = 'Retrying…';
    if (!state.sendQueue.includes(id)) state.sendQueue.push(id);
    renderTransferItem(t);
    updateOverallProgress();
    updateWakeLock();
    processSendQueue();
  }

  function cancelTransfer(id) {
    const t = state.transfers.get(id);
    if (!t) return;
    t.cancelled = true;
    t.status = 'cancelled';
    t.note = 'Cancelled';
    if (t.acceptResolver) {
      t.acceptResolver(false);
      t.acceptResolver = null;
    }
    wakePausedWaiters(t);
    wakeAckWaiters(t);
    if (state.activeRecvId === id) state.activeRecvId = null;
    if (t.endFallbackTimer) {
      clearTimeout(t.endFallbackTimer);
      t.endFallbackTimer = null;
    }
    t.turboLaneBuffers?.clear();
    t.turboMemChunks = [];
    closeWritableSafely(t, true);
    t.memoryChunks = [];
    sendControl({ type: 'file-cancel', id });
    renderTransferItem(t);
    updateOverallProgress();
    updateWakeLock();
  }

  /* --------------------------------------------------------------------------
     UI Rendering
     -------------------------------------------------------------------------- */
  function switchMode(mode) {
    state.mode = mode;
    el.tabHost.classList.toggle('active', mode === 'host');
    el.tabHost.setAttribute('aria-selected', String(mode === 'host'));
    el.tabJoin.classList.toggle('active', mode === 'join');
    el.tabJoin.setAttribute('aria-selected', String(mode === 'join'));
    el.hostView.classList.toggle('active', mode === 'host');
    el.joinView.classList.toggle('active', mode === 'join');
    if (mode === 'join') setTimeout(() => el.joinCodeInput.focus(), 50);
  }

  function enterWorkspace(roomCode) {
    el.connectPanel.hidden = true;
    el.heroSection.hidden = true;
    el.featuresStrip.hidden = true;
    el.workspacePanel.hidden = false;
    el.activeRoomLabel.textContent = roomCode;
    el.autoAcceptQuick.checked = state.settings.autoAccept;
    setStatus('connected', 'Connected P2P');
  }

  function leaveWorkspace() {
    el.workspacePanel.hidden = true;
    el.connectPanel.hidden = false;
    el.heroSection.hidden = false;
    el.featuresStrip.hidden = false;
    switchMode('host');
  }

  function renderQr(url) {
    el.qrContainer.innerHTML = '';
    if (typeof window.QRCode === 'function') {
      new window.QRCode(el.qrContainer, {
        text: url,
        width: 140,
        height: 140,
        colorDark: '#0f172a',
        colorLight: '#ffffff',
        correctLevel: window.QRCode.CorrectLevel.M
      });
    } else {
      el.qrContainer.innerHTML = '<div class="qr-placeholder">QR unavailable offline</div>';
    }
  }

  function renderPreQueue() {
    if (state.preQueue.length === 0) {
      el.preQueueList.innerHTML = '';
      el.preQueueLabel.textContent = 'Pre-select files or drop a folder to send on connect';
      return;
    }
    const total = state.preQueue.reduce((s, item) => s + item.file.size, 0);
    el.preQueueLabel.textContent = `${state.preQueue.length} item${state.preQueue.length > 1 ? 's' : ''} queued (${formatBytes(total)}) — add more`;
    el.preQueueList.innerHTML = state.preQueue
      .slice(0, 12)
      .map(
        (item, idx) => `
      <span class="chip">
        <span class="chip-name" title="${escapeHtml(item.relPath)}">${getFileIcon(item.file.name)} ${escapeHtml(item.file.name)}</span>
        <span class="chip-size">${formatBytes(item.file.size)}</span>
        <button class="chip-remove" type="button" data-remove-pre="${idx}" aria-label="Remove">&times;</button>
      </span>`
      )
      .join('') + (state.preQueue.length > 12 ? `<span class="chip">+${state.preQueue.length - 12} more</span>` : '');
  }

  function updateQueueHeader() {
    const count = state.transfers.size;
    el.transferCount.textContent = String(count);
    el.queueEmpty.hidden = count > 0;
    let hasDone = false;
    for (const t of state.transfers.values()) {
      if (t.status === 'done' || t.status === 'cancelled' || t.status === 'error') {
        hasDone = true;
        break;
      }
    }
    el.clearDoneBtn.hidden = !hasDone;
  }

  function renderTransferItem(t) {
    let row = document.getElementById('tx-' + t.id);
    if (!row) {
      row = document.createElement('div');
      row.id = 'tx-' + t.id;
      row.className = 'transfer-item';
      el.transferList.prepend(row);
    }

    row.dataset.status = t.status;
    const pct = t.size > 0 ? Math.min(100, (t.transferred / t.size) * 100) : t.status === 'done' ? 100 : 0;

    let statusText = '';
    if (t.status === 'queued') statusText = 'Queued';
    else if (t.status === 'awaiting-accept') {
      if (t.dir === 'recv' && !hasDiskStreamAPI && t.size > 1024 * 1024 * 1024) {
        statusText = '⚠ >1 GB RAM mode (use Chrome/Edge desktop)';
      } else {
        statusText = t.dir === 'send' ? 'Waiting for accept' : 'Ready to receive';
      }
    }
    else if (t.status === 'transferring') {
      statusText = `${pct.toFixed(1)}% · ${formatSpeed(t.speedBps)}${t.etaSec > 0 ? ' · ETA ' + formatEta(t.etaSec) : ''}`;
    } else if (t.status === 'paused') statusText = 'Paused';
    else if (t.status === 'done') statusText = t.note || 'Completed';
    else if (t.status === 'cancelled') statusText = t.note || 'Cancelled';
    else if (t.status === 'error') statusText = t.note || 'Error';

    const actions = [];
    if (t.dir === 'recv' && t.status === 'awaiting-accept') {
      if (hasDiskStreamAPI) {
        actions.push(`<button class="btn btn-primary btn-sm" type="button" data-action="accept-disk" data-id="${t.id}">Save to Disk</button>`);
        actions.push(`<button class="btn btn-secondary btn-sm" type="button" data-action="accept-mem" data-id="${t.id}" title="Keep in browser RAM (for smaller files)">In Memory</button>`);
      } else {
        actions.push(`<button class="btn btn-primary btn-sm" type="button" data-action="accept-mem" data-id="${t.id}">Accept</button>`);
      }
      actions.push(`<button class="btn btn-danger-soft btn-sm" type="button" data-action="decline" data-id="${t.id}">Decline</button>`);
    } else if (t.status === 'transferring' || t.status === 'paused') {
      actions.push(`<button class="btn btn-secondary btn-sm" type="button" data-action="pause" data-id="${t.id}">${t.paused ? 'Resume' : 'Pause'}</button>`);
      actions.push(`<button class="btn btn-danger-soft btn-sm" type="button" data-action="cancel" data-id="${t.id}">Cancel</button>`);
    } else if (t.status === 'awaiting-accept' && t.dir === 'send') {
      actions.push(`<button class="btn btn-danger-soft btn-sm" type="button" data-action="cancel" data-id="${t.id}">Cancel</button>`);
    } else if (t.status === 'done' && t.dir === 'recv' && t.downloadUrl) {
      actions.push(`<button class="btn btn-primary btn-sm" type="button" data-action="download" data-id="${t.id}">Download</button>`);
    } else if ((t.status === 'error' || t.status === 'cancelled') && t.dir === 'send' && t.file && state.isConnected) {
      actions.push(`<button class="btn btn-secondary btn-sm" type="button" data-action="retry" data-id="${t.id}">Retry</button>`);
    }

    const displayLabel = t.relPath && t.relPath !== t.name ? t.relPath : t.name;

    row.innerHTML = `
      <div class="transfer-top">
        <div class="file-dir ${t.dir}" aria-hidden="true">
          ${getFileIcon(t.name)}
          <span class="file-dir-arrow">${t.dir === 'send' ? '↑' : '↓'}</span>
        </div>
        <div class="file-info">
          <div class="file-name" title="${escapeHtml(displayLabel)}">${escapeHtml(displayLabel)}</div>
          <div class="file-meta">
            <span>${formatBytes(t.transferred)} / ${formatBytes(t.size)}</span>
            <span class="file-status-tag">${escapeHtml(statusText)}</span>
          </div>
        </div>
        <div class="file-actions">${actions.join('')}</div>
      </div>
      <div class="progress-track">
        <div class="progress-bar" style="width:${pct.toFixed(2)}%"></div>
      </div>
    `;

    updateQueueHeader();
  }

  /* --------------------------------------------------------------------------
     Settings & Modals
     -------------------------------------------------------------------------- */
  function openModal(modalEl) {
    if (modalEl === el.helpModal) {
      el.quickBaseUrlInput.value = state.settings.publicBaseUrl || '';
    }
    modalEl.hidden = false;
  }

  function closeModal(modalEl) {
    modalEl.hidden = true;
  }

  function syncSettingsUI() {
    el.publicBaseUrlInput.value = state.settings.publicBaseUrl || '';
    el.chunkSizeSelect.value = String(state.settings.chunkSize);
    el.turboModeToggle.checked = Boolean(state.settings.turboMode);
    el.preferDiskToggle.checked = Boolean(state.settings.preferDisk);
    el.preferDiskToggle.disabled = !hasDiskStreamAPI;
    el.autoAcceptSetting.checked = Boolean(state.settings.autoAccept);
    el.autoAcceptQuick.checked = Boolean(state.settings.autoAccept);
    el.turnUrlInput.value = state.settings.turnUrl || '';
    el.turnUserInput.value = state.settings.turnUser || '';
    el.turnPassInput.value = state.settings.turnPass || '';
    el.forceRelayToggle.checked = Boolean(state.settings.forceRelay);
    applySoundUI();
  }

  /* --------------------------------------------------------------------------
     Live Network & NAT Self-Test Diagnostic
     -------------------------------------------------------------------------- */
  async function runNetworkDiagnostics() {
    el.runDiagBtn.disabled = true;
    el.runDiagBtn.textContent = 'Testing…';
    el.diagResultBox.hidden = false;
    el.diagResultBox.innerHTML = '<div>Checking signaling server, STUN &amp; NAT type…</div>';

    // 1) Measure signaling latency
    let sigText = 'Failed';
    let sigClass = 'diag-bad';
    try {
      const t0 = performance.now();
      const resp = await fetch(`https://0.peerjs.com/peerjs/id?ts=${Date.now()}&version=1.5.4`, { cache: 'no-store' });
      const ms = Math.round(performance.now() - t0);
      if (resp.ok) {
        sigText = `OK (${ms} ms)`;
        sigClass = ms < 600 ? 'diag-ok' : 'diag-warn';
      } else {
        sigText = `HTTP ${resp.status}`;
        sigClass = 'diag-warn';
      }
    } catch {
      sigText = 'Blocked / Offline';
      sigClass = 'diag-bad';
    }

    // 2) Harvest ICE candidates to classify NAT behavior
    let hostCount = 0;
    let srflxPorts = new Set();
    let relayCount = 0;
    let iceHarvestMs = 0;
    try {
      const t1 = performance.now();
      const pc = new RTCPeerConnection({ iceServers: buildIceServers() });
      pc.createDataChannel('diag');
      await new Promise((resolve) => {
        const done = () => {
          iceHarvestMs = Math.round(performance.now() - t1);
          resolve();
        };
        const timer = setTimeout(done, 4500);
        pc.onicecandidate = (ev) => {
          if (!ev.candidate) {
            clearTimeout(timer);
            done();
            return;
          }
          const c = ev.candidate.candidate || '';
          const parts = c.split(' ');
          const port = parts[5];
          if (c.includes('typ host')) hostCount++;
          else if (c.includes('typ srflx') && port) srflxPorts.add(port);
          else if (c.includes('typ relay')) relayCount++;
        };
        pc.createOffer().then((offer) => pc.setLocalDescription(offer)).catch(() => {
          clearTimeout(timer);
          done();
        });
      });
      pc.close();
    } catch {
      /* ignore */
    }

    let natLabel = 'Unknown / Blocked UDP';
    let natClass = 'diag-bad';
    let advice = 'UDP blocked by firewall — add a free TURN server above.';
    if (srflxPorts.size === 1) {
      natLabel = 'Cone NAT (Direct P2P Ready)';
      natClass = 'diag-ok';
      advice = relayCount > 0 ? 'Best setup! Direct P2P + TURN Relay backup active.' : 'Great for Wi-Fi. Add TURN if connecting to strict 4G/5G.';
    } else if (srflxPorts.size > 1) {
      natLabel = 'Symmetric NAT (Strict 4G/5G)';
      natClass = 'diag-warn';
      advice = relayCount > 0 ? 'TURN Relay active — cross-network transfers will work!' : 'Strict NAT detected! Paste free Metered TURN JSON above for reliable connects.';
    } else if (relayCount > 0) {
      natLabel = 'Relay Only (TURN Working)';
      natClass = 'diag-ok';
      advice = 'Direct UDP restricted, but TURN Relay is working!';
    }

    el.diagResultBox.innerHTML = `
      <div class="diag-row"><span>Signaling (0.peerjs.com)</span><span class="${sigClass}">${escapeHtml(sigText)}</span></div>
      <div class="diag-row"><span>ICE Harvest Time</span><span>${iceHarvestMs} ms</span></div>
      <div class="diag-row"><span>Candidates</span><span>host:${hostCount} · srflx:${srflxPorts.size} · relay:${relayCount}</span></div>
      <div class="diag-row"><span>Detected NAT</span><span class="${natClass}">${escapeHtml(natLabel)}</span></div>
      <div style="margin-top:4px;color:var(--text-dim);font-family:var(--font-sans)">${escapeHtml(advice)}</div>
    `;
    el.runDiagBtn.disabled = false;
    el.runDiagBtn.textContent = 'Test Again';
  }

  /* --------------------------------------------------------------------------
     Event Wiring
     -------------------------------------------------------------------------- */
  function bindEvents() {
    el.tabHost.addEventListener('click', () => switchMode('host'));
    el.tabJoin.addEventListener('click', () => switchMode('join'));

    el.themeToggleBtn.addEventListener('click', () => {
      const next = state.settings.theme === 'dark' ? 'light' : 'dark';
      applyTheme(next);
      toast(`${next === 'light' ? 'Light' : 'Dark'} mode enabled`);
    });

    el.soundToggleBtn.addEventListener('click', () => {
      state.settings.sound = !state.settings.sound;
      saveSettingsToStorage();
      applySoundUI();
      toast(state.settings.sound ? 'Sound chime ON' : 'Sound chime OFF');
    });

    const copyCodeAction = async () => {
      const ok = await copyText(state.myRoomCode);
      toast(ok ? `Code ${state.myRoomCode} copied!` : 'Copy failed — select manually.', ok ? 'ok' : 'error');
    };
    el.copyCodeBtn.addEventListener('click', copyCodeAction);
    el.myRoomCode.addEventListener('click', copyCodeAction);

    const copyLinkAction = async () => {
      const url = buildShareUrl(state.activeRoomCode || state.myRoomCode);
      const ok = await copyText(url);
      if (ok && isLocalHostUrl(url)) {
        toast('Local link copied! (Use a public host for other devices.)', 'info', 4000);
      } else {
        toast(ok ? 'Public share link copied!' : 'Copy failed.', ok ? 'ok' : 'error');
      }
    };
    el.copyLinkBtn.addEventListener('click', copyLinkAction);
    el.workspaceCopyLinkBtn.addEventListener('click', copyLinkAction);

    el.copyInviteBtn.addEventListener('click', async () => {
      const ok = await copyText(buildInviteMessage(state.myRoomCode));
      toast(ok ? 'Invite message copied (Code + Link)!' : 'Copy failed.', ok ? 'ok' : 'error');
    });

    if (navigator.share) {
      el.nativeShareBtn.hidden = false;
      el.nativeShareBtn.addEventListener('click', async () => {
        try {
          await navigator.share({
            title: 'SwiftDrop File Share',
            text: `Join my SwiftDrop room (Code: ${state.myRoomCode})`,
            url: buildShareUrl(state.myRoomCode)
          });
        } catch {
          /* cancelled */
        }
      });
    }

    el.regenCodeBtn.addEventListener('click', () => {
      createHostPeer(generateRoomCode());
      toast('Generated a new room code.');
    });

    // Pre-queue files & folders
    el.preQueueDropzone.addEventListener('click', (e) => {
      if (e.target === el.preQueueFolderBtn) return;
      el.preQueueInput.click();
    });
    el.preQueueFolderBtn.addEventListener('click', (e) => {
      e.stopPropagation();
      el.preQueueFolderInput.click();
    });
    el.preQueueInput.addEventListener('change', (e) => {
      enqueueFilesToSend(e.target.files);
      e.target.value = '';
    });
    el.preQueueFolderInput.addEventListener('change', (e) => {
      enqueueFilesToSend(e.target.files);
      e.target.value = '';
    });
    wireDropTarget(el.preQueueDropzone, async (dt) => {
      const entries = await extractFilesFromDataTransfer(dt);
      enqueueFileEntries(entries);
    });
    el.preQueueList.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-remove-pre]');
      if (!btn) return;
      state.preQueue.splice(Number(btn.dataset.removePre), 1);
      renderPreQueue();
    });

    // Join form (supports room code OR pasted link)
    el.joinForm.addEventListener('submit', (e) => {
      e.preventDefault();
      connectToRoom(el.joinCodeInput.value);
    });
    el.joinCodeInput.addEventListener('input', () => setJoinError(''));
    el.retryConnectBtn.addEventListener('click', () => {
      const code = el.joinCodeInput.value || lastJoinAttemptCode;
      if (code) connectToRoom(code, 1);
    });
    el.openTurnSetupBtn.addEventListener('click', () => {
      syncSettingsUI();
      openModal(el.settingsModal);
      setTimeout(() => {
        el.turnJsonInput.scrollIntoView({ behavior: 'smooth', block: 'center' });
        el.turnJsonInput.focus();
      }, 120);
    });

    // Auto-fill TURN fields when user pastes Metered iceServers JSON
    el.turnJsonInput.addEventListener('input', () => {
      const parsed = parseTurnJsonSnippet(el.turnJsonInput.value);
      if (parsed) {
        el.turnUrlInput.value = parsed.turnUrl;
        el.turnUserInput.value = parsed.turnUser;
        el.turnPassInput.value = parsed.turnPass;
        toast('TURN credentials auto-filled from JSON!', 'ok');
      }
    });

    // Keep PeerJS signaling alive when returning from WhatsApp / background tabs or switching Wi-Fi ↔ 4G/5G
    const reconnectSignaling = (reason) => {
      if (state.peer && !state.peer.destroyed && state.peer.disconnected && !state.isConnected) {
        try {
          state.peer.reconnect();
          toast(reason, 'info', 2000);
        } catch {
          /* ignore */
        }
      }
    };
    document.addEventListener('visibilitychange', () => {
      if (document.visibilityState === 'visible') reconnectSignaling('Reconnected to room signaling…');
    });
    window.addEventListener('online', () => {
      reconnectSignaling('Network changed — reconnecting room…');
    });
    el.runDiagBtn.addEventListener('click', () => runNetworkDiagnostics());

    // Disconnect
    el.disconnectBtn.addEventListener('click', () => {
      destroyPeer();
      for (const t of state.transfers.values()) {
        closeWritableSafely(t, true);
        if (t.downloadUrl) URL.revokeObjectURL(t.downloadUrl);
      }
      state.transfers.clear();
      el.transferList.innerHTML = '';
      state.sendQueue = [];
      state.activeSendId = null;
      state.activeRecvId = null;
      state.totalBytesShared = 0;
      state.peakSpeedBps = 0;
      state.speedTracker.window = [];
      state.notesCount = 0;
      el.noteCount.textContent = '0';
      el.clearNotesBtn.hidden = true;
      el.noteList.innerHTML = '';
      el.noteList.appendChild(el.noteEmpty);
      el.noteEmpty.hidden = false;
      updateQueueHeader();
      updateOverallProgress();
      updateWakeLock();
      leaveWorkspace();
      createHostPeer(generateRoomCode());
      toast('Disconnected.');
    });

    // Workspace dropzone (files & folders)
    el.dropzone.addEventListener('click', () => el.fileInput.click());
    el.pickFilesBtn.addEventListener('click', () => el.fileInput.click());
    el.pickFolderBtn.addEventListener('click', () => el.folderInput.click());
    el.fileInput.addEventListener('change', (e) => {
      enqueueFilesToSend(e.target.files);
      e.target.value = '';
    });
    el.folderInput.addEventListener('change', (e) => {
      enqueueFilesToSend(e.target.files);
      e.target.value = '';
    });
    wireDropTarget(el.dropzone, async (dt) => {
      const entries = await extractFilesFromDataTransfer(dt);
      enqueueFileEntries(entries);
    });

    // Full-window drag overlay when connected
    window.addEventListener('dragenter', (e) => {
      if (!state.isConnected) return;
      if (!e.dataTransfer?.types?.includes('Files')) return;
      e.preventDefault();
      state.dragDepth++;
      el.dropOverlay.hidden = false;
    });
    window.addEventListener('dragover', (e) => {
      if (state.isConnected && e.dataTransfer?.types?.includes('Files')) e.preventDefault();
    });
    window.addEventListener('dragleave', () => {
      if (!state.isConnected) return;
      state.dragDepth = Math.max(0, state.dragDepth - 1);
      if (state.dragDepth === 0) el.dropOverlay.hidden = true;
    });
    window.addEventListener('drop', async (e) => {
      if (!state.isConnected) return;
      if (e.dataTransfer?.files?.length || e.dataTransfer?.items?.length) {
        e.preventDefault();
        state.dragDepth = 0;
        el.dropOverlay.hidden = true;
        if (!el.dropzone.contains(e.target)) {
          const entries = await extractFilesFromDataTransfer(e.dataTransfer);
          enqueueFileEntries(entries);
        }
      }
    });

    // Notes form
    el.noteForm.addEventListener('submit', (e) => {
      e.preventDefault();
      const text = el.noteInput.value.trim();
      if (!text) return;
      const sent = sendControl({ type: 'note', text, ts: Date.now() });
      if (sent) {
        addNoteItem(text, 'sent');
        el.noteInput.value = '';
      } else {
        toast('Not connected.', 'error');
      }
    });
    el.noteInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        el.noteForm.requestSubmit();
      }
    });
    el.clearNotesBtn.addEventListener('click', () => {
      state.notesCount = 0;
      el.noteCount.textContent = '0';
      el.clearNotesBtn.hidden = true;
      el.noteList.innerHTML = '';
      el.noteList.appendChild(el.noteEmpty);
      el.noteEmpty.hidden = false;
    });

    // Quick auto-accept toggle
    el.autoAcceptQuick.addEventListener('change', () => {
      state.settings.autoAccept = el.autoAcceptQuick.checked;
      el.autoAcceptSetting.checked = state.settings.autoAccept;
      saveSettingsToStorage();
    });

    // Transfer item actions
    el.transferList.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-action]');
      if (!btn) return;
      const action = btn.dataset.action;
      const id = btn.dataset.id;
      const t = state.transfers.get(id);
      if (!t) return;

      if (action === 'accept-disk') acceptIncomingTransfer(id, 'disk');
      else if (action === 'accept-mem') acceptIncomingTransfer(id, 'memory');
      else if (action === 'decline') declineIncomingTransfer(id);
      else if (action === 'pause') togglePauseTransfer(id);
      else if (action === 'cancel') cancelTransfer(id);
      else if (action === 'retry') retrySendTransfer(id);
      else if (action === 'download' && t.downloadUrl) triggerDownload(t.downloadUrl, t.name);
    });

    el.clearDoneBtn.addEventListener('click', () => {
      for (const [id, t] of Array.from(state.transfers.entries())) {
        if (t.status === 'done' || t.status === 'cancelled' || t.status === 'error') {
          if (t.downloadUrl) URL.revokeObjectURL(t.downloadUrl);
          state.transfers.delete(id);
          const row = document.getElementById('tx-' + id);
          if (row) row.remove();
        }
      }
      updateQueueHeader();
      updateOverallProgress();
    });

    // Modals & Public Link guide
    el.openSettingsBtn.addEventListener('click', () => {
      syncSettingsUI();
      openModal(el.settingsModal);
    });
    el.openHelpBtn.addEventListener('click', () => openModal(el.helpModal));
    el.openPublicGuideInline.addEventListener('click', () => openModal(el.helpModal));

    el.copyTunnelCmdBtn.addEventListener('click', async () => {
      const ok = await copyText(el.tunnelCmd.textContent.trim());
      toast(ok ? 'Tunnel command copied!' : 'Copy failed.', ok ? 'ok' : 'error');
    });

    el.applyQuickBaseUrlBtn.addEventListener('click', () => {
      const cleaned = normalizePublicBaseUrl(el.quickBaseUrlInput.value);
      if (el.quickBaseUrlInput.value.trim() && !cleaned) {
        toast('Enter a valid URL (e.g. https://mysite.netlify.app)', 'error');
        return;
      }
      state.settings.publicBaseUrl = cleaned;
      saveSettingsToStorage();
      refreshShareLinkUI(state.myRoomCode);
      closeModal(el.helpModal);
      toast(cleaned ? 'Public Share Link updated!' : 'Reverted to default site URL.', 'ok');
    });

    document.querySelectorAll('[data-close-modal]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const target = document.getElementById(btn.dataset.closeModal);
        if (target) closeModal(target);
      });
    });

    [el.settingsModal, el.helpModal].forEach((backdrop) => {
      backdrop.addEventListener('click', (e) => {
        if (e.target === backdrop) closeModal(backdrop);
      });
    });

    el.resetSettingsBtn.addEventListener('click', () => {
      state.settings = { ...DEFAULT_SETTINGS, theme: state.settings.theme };
      syncSettingsUI();
      toast('Defaults restored (click Save to apply).');
    });

    el.saveSettingsBtn.addEventListener('click', () => {
      const cleanedUrl = normalizePublicBaseUrl(el.publicBaseUrlInput.value);
      if (el.publicBaseUrlInput.value.trim() && !cleanedUrl) {
        toast('Please enter a valid Public Base URL.', 'error');
        return;
      }
      state.settings.publicBaseUrl = cleanedUrl;
      state.settings.chunkSize = Number(el.chunkSizeSelect.value);
      if (!Number.isFinite(state.settings.chunkSize)) state.settings.chunkSize = 0;
      state.settings.turboMode = el.turboModeToggle.checked;
      state.settings.preferDisk = el.preferDiskToggle.checked;
      state.settings.autoAccept = el.autoAcceptSetting.checked;
      state.settings.sound = el.soundSettingToggle.checked;
      state.settings.turnUrl = el.turnUrlInput.value.trim();
      state.settings.turnUser = el.turnUserInput.value.trim();
      state.settings.turnPass = el.turnPassInput.value;
      state.settings.forceRelay = el.forceRelayToggle.checked;
      saveSettingsToStorage();
      applySoundUI();
      updateTurboBadge();
      el.autoAcceptQuick.checked = state.settings.autoAccept;
      refreshShareLinkUI(state.myRoomCode);
      closeModal(el.settingsModal);

      if (state.isConnected) {
        const localMax = getLocalMaxMessageSize(state.conn);
        state.negotiatedChunkSize = resolveChunkSize(localMax, state.peerMaxMessageSize);
        el.peerProtoInfo.textContent = `E2E WebRTC · ${Math.round(state.negotiatedChunkSize / 1024)} KB chunks`;
        toast('Settings applied!');
      } else {
        createHostPeer(state.myRoomCode || generateRoomCode());
        toast('Settings saved & room updated!', 'ok');
      }
    });

    window.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') {
        closeModal(el.settingsModal);
        closeModal(el.helpModal);
      }
    });

    window.addEventListener('beforeunload', (e) => {
      if (hasActiveTransfers()) {
        e.preventDefault();
        e.returnValue = '';
      }
    });
  }

  function wireDropTarget(target, onDropDT) {
    target.addEventListener('dragenter', (e) => {
      e.preventDefault();
      target.classList.add('dragover');
    });
    target.addEventListener('dragover', (e) => {
      e.preventDefault();
      target.classList.add('dragover');
    });
    target.addEventListener('dragleave', () => {
      target.classList.remove('dragover');
    });
    target.addEventListener('drop', (e) => {
      e.preventDefault();
      e.stopPropagation();
      target.classList.remove('dragover');
      if (e.dataTransfer) onDropDT(e.dataTransfer);
    });
  }

  /* --------------------------------------------------------------------------
     Bootstrap
     -------------------------------------------------------------------------- */
  function init() {
    applyTheme(state.settings.theme);

    if (hasDiskStreamAPI) {
      el.diskModeBadge.innerHTML =
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg> 100 GB+ Disk Mode Ready';
    } else {
      el.diskModeBadge.innerHTML =
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg> Memory Mode (HTTPS Chrome for 100 GB+)';
    }

    syncSettingsUI();
    bindEvents();

    // Check URL auto-join (?room=CODE, ?r=CODE, or #CODE)
    const params = new URLSearchParams(window.location.search);
    const hashRaw = (window.location.hash || '').replace(/^#/, '');
    const joinCode = normalizeRoomCode(params.get('room') || params.get('r') || (hashRaw.length >= 4 ? hashRaw : ''));

    if (joinCode && joinCode.length >= 4) {
      switchMode('join');
      el.joinCodeInput.value = joinCode;
      // Keep a DIFFERENT code ready if user later switches to Send tab
      let fallbackHost = generateRoomCode();
      if (fallbackHost === joinCode) fallbackHost = generateRoomCode();
      state.myRoomCode = fallbackHost;
      el.myRoomCode.textContent = state.myRoomCode;
      refreshShareLinkUI(state.myRoomCode);
      // Connect immediately (no artificial startup delay)
      connectToRoom(joinCode, 1);
    } else {
      // Reuse saved session room code so accidental page refresh doesn't break a shared link
      createHostPeer(getOrCreateHostCode());
    }
  }

  init();
})();
