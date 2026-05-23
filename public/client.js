let peerConfig = {
  iceServers: [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' }
  ]
};

let ws = null;
let peerConnection = null;
let dataChannel = null;
let isInitiator = false;
let iceGatheringTimeout = null;
let connectionTimeout = null;
let retryCount = 0;
const MAX_RETRIES = 3;

const CHUNK_SIZE = 16384;
let selectedFile = null;
let fileReceiver = null;
let fileSender = null;

const elements = {
  lobby: document.getElementById('lobby'),
  room: document.getElementById('room'),
  createRoomBtn: document.getElementById('createRoomBtn'),
  joinRoomBtn: document.getElementById('joinRoomBtn'),
  roomIdInput: document.getElementById('roomIdInput'),
  currentRoomId: document.getElementById('currentRoomId'),
  status: document.getElementById('status'),
  messages: document.getElementById('messages'),
  messageInput: document.getElementById('messageInput'),
  sendBtn: document.getElementById('sendBtn'),
  leaveBtn: document.getElementById('leaveBtn'),
  lobbyError: document.getElementById('lobbyError'),
  fileInput: document.getElementById('fileInput'),
  fileLabel: document.getElementById('fileLabel'),
  fileName: document.getElementById('fileName'),
  sendFileBtn: document.getElementById('sendFileBtn')
};

async function fetchIceConfig() {
  try {
    const response = await fetch('/api/ice-config');
    if (response.ok) {
      const config = await response.json();
      peerConfig = config;
      console.log('获取到ICE配置:', peerConfig.iceServers.length, '个STUN服务器');
    }
  } catch (error) {
    console.warn('获取ICE配置失败，使用默认配置:', error);
  }
}

function initWebSocket() {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  ws = new WebSocket(`${protocol}//${window.location.host}`);
  
  ws.onopen = () => {
    console.log('WebSocket 连接已建立');
  };

  ws.onmessage = async (event) => {
    const message = JSON.parse(event.data);
    handleSignalingMessage(message);
  };

  ws.onclose = () => {
    console.log('WebSocket 连接已关闭');
  };

  ws.onerror = (error) => {
    console.error('WebSocket 错误:', error);
  };
}

async function handleSignalingMessage(message) {
  switch (message.type) {
    case 'room-created':
      showRoom(message.roomId);
      updateStatus('等待对方加入...', 'waiting');
      break;

    case 'room-joined':
      showRoom(message.roomId);
      break;

    case 'user-joined':
      isInitiator = message.initiator;
      retryCount = 0;
      if (isInitiator) {
        await createOffer();
      }
      updateStatus('正在建立P2P连接...', 'waiting');
      break;

    case 'offer':
      await handleOffer(message.sdp);
      break;

    case 'answer':
      await handleAnswer(message.sdp);
      break;

    case 'ice-candidate':
      await handleIceCandidate(message.candidate);
      break;

    case 'user-left':
      handleUserLeft();
      break;

    case 'error':
      showLobbyError(message.message);
      break;
  }
}

async function createPeerConnection() {
  clearTimeouts();
  
  console.log('创建PeerConnection，配置:', peerConfig);
  peerConnection = new RTCPeerConnection(peerConfig);

  peerConnection.onicecandidate = (event) => {
    if (event.candidate) {
      console.log('收集到ICE候选:', event.candidate.protocol, event.candidate.candidate.substring(0, 60) + '...');
      ws.send(JSON.stringify({
        type: 'ice-candidate',
        candidate: event.candidate
      }));
    } else {
      console.log('ICE候选收集完成');
    }
  };

  peerConnection.onicegatheringstatechange = () => {
    console.log('ICE收集状态:', peerConnection.iceGatheringState);
    if (peerConnection.iceGatheringState === 'complete') {
      clearTimeout(iceGatheringTimeout);
    }
  };

  peerConnection.oniceconnectionstatechange = () => {
    console.log('ICE连接状态:', peerConnection.iceConnectionState);
    handleIceConnectionState();
  };

  peerConnection.onconnectionstatechange = () => {
    console.log('连接状态:', peerConnection.connectionState);
    handleConnectionState();
  };

  peerConnection.onsignalingstatechange = () => {
    console.log('信令状态:', peerConnection.signalingState);
  };

  peerConnection.ondatachannel = (event) => {
    console.log('收到数据通道:', event.channel.label);
    dataChannel = event.channel;
    setupDataChannel();
  };

  iceGatheringTimeout = setTimeout(() => {
    console.warn('ICE收集超时，继续...');
  }, 10000);

  connectionTimeout = setTimeout(() => {
    if (peerConnection && peerConnection.connectionState !== 'connected') {
      console.warn('连接超时，尝试重连...');
      handleConnectionTimeout();
    }
  }, 30000);
}

function handleIceConnectionState() {
  const state = peerConnection.iceConnectionState;
  switch (state) {
    case 'checking':
      updateStatus('正在检查网络连接...', 'waiting');
      break;
    case 'connected':
      updateStatus('ICE已连接，正在建立数据通道...', 'waiting');
      break;
    case 'completed':
      updateStatus('P2P连接已建立！', 'connected');
      enableChat();
      addSystemMessage('P2P连接已建立 (ICE完成)');
      clearTimeout(connectionTimeout);
      break;
    case 'failed':
      console.error('ICE连接失败');
      if (retryCount < MAX_RETRIES) {
        retryCount++;
        updateStatus(`连接失败，正在重试 (${retryCount}/${MAX_RETRIES})...`, 'waiting');
        setTimeout(() => retryConnection(), 2000);
      } else {
        updateStatus('连接失败，请检查网络或重新创建房间', 'disconnected');
        addSystemMessage('P2P连接失败，可能是网络环境限制');
      }
      break;
    case 'disconnected':
      updateStatus('连接断开', 'disconnected');
      disableChat();
      break;
  }
}

function handleConnectionState() {
  const state = peerConnection.connectionState;
  switch (state) {
    case 'connected':
      updateStatus('已连接！可以开始聊天', 'connected');
      enableChat();
      addSystemMessage('P2P连接已建立');
      clearTimeout(connectionTimeout);
      break;
    case 'failed':
      console.error('连接失败');
      break;
    case 'disconnected':
      updateStatus('连接断开', 'disconnected');
      disableChat();
      break;
    case 'closed':
      break;
  }
}

function handleConnectionTimeout() {
  if (retryCount < MAX_RETRIES) {
    retryCount++;
    updateStatus(`连接超时，正在重试 (${retryCount}/${MAX_RETRIES})...`, 'waiting');
    retryConnection();
  } else {
    updateStatus('连接超时，请检查网络', 'disconnected');
    addSystemMessage('连接超时，可能是网络环境限制');
  }
}

async function retryConnection() {
  if (peerConnection) {
    peerConnection.close();
  }
  
  await new Promise(resolve => setTimeout(resolve, 500));
  
  if (isInitiator) {
    await createOffer();
  }
}

function setupDataChannel() {
  dataChannel.onopen = () => {
    console.log('数据通道已打开');
    updateStatus('已连接！可以开始聊天', 'connected');
    enableChat();
    addSystemMessage('数据通道已建立');
  };

  dataChannel.onmessage = (event) => {
    handleDataChannelMessage(event.data);
  };

  dataChannel.onclose = () => {
    console.log('数据通道已关闭');
  };

  dataChannel.onerror = (error) => {
    console.error('数据通道错误:', error);
  };
}

function handleDataChannelMessage(data) {
  if (typeof data === 'string') {
    try {
      const message = JSON.parse(data);
      if (message.type === 'file-info') {
        handleFileInfo(message);
      } else if (message.type === 'file-chunk') {
        handleFileChunk(message);
      } else if (message.type === 'file-complete') {
        handleFileComplete();
      } else if (message.type === 'text') {
        addMessage(message.content, 'remote');
      }
    } catch (e) {
      addMessage(data, 'remote');
    }
  }
}

function formatFileSize(bytes) {
  if (bytes < 1024) return bytes + ' B';
  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
  if (bytes < 1024 * 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
  return (bytes / (1024 * 1024 * 1024)).toFixed(1) + ' GB';
}

function getFileIcon(filename) {
  const ext = filename.split('.').pop().toLowerCase();
  const icons = {
    pdf: '📄', doc: '📝', docx: '📝', txt: '📃',
    jpg: '🖼️', jpeg: '🖼️', png: '🖼️', gif: '🖼️', svg: '🎨',
    mp3: '🎵', wav: '🎵', flac: '🎵',
    mp4: '🎬', avi: '🎬', mov: '🎬',
    zip: '📦', rar: '📦', '7z': '📦',
    js: '💻', html: '🌐', css: '🎨', json: '📋'
  };
  return icons[ext] || '📁';
}

function handleFileInfo(message) {
  fileReceiver = {
    name: message.name,
    size: message.size,
    type: message.type,
    chunks: [],
    receivedSize: 0,
    totalChunks: Math.ceil(message.size / CHUNK_SIZE)
  };
  addFileMessage(fileReceiver, 'remote', false);
  console.log('准备接收文件:', fileReceiver.name, formatFileSize(fileReceiver.size));
}

function handleFileChunk(message) {
  if (!fileReceiver) return;
  
  const chunkData = Uint8Array.from(atob(message.data), c => c.charCodeAt(0));
  fileReceiver.chunks.push(chunkData);
  fileReceiver.receivedSize += chunkData.length;
  
  const progress = Math.round((fileReceiver.receivedSize / fileReceiver.size) * 100);
  updateFileProgress(fileReceiver.name, progress, 'remote');
  
  console.log(`接收进度: ${progress}% (${formatFileSize(fileReceiver.receivedSize)}/${formatFileSize(fileReceiver.size)})`);
}

function handleFileComplete() {
  if (!fileReceiver) return;
  
  const blob = new Blob(fileReceiver.chunks, { type: fileReceiver.type });
  fileReceiver.url = URL.createObjectURL(blob);
  
  updateFileMessage(fileReceiver, 'remote', true);
  addSystemMessage(`文件接收完成: ${fileReceiver.name}`);
  console.log('文件接收完成:', fileReceiver.name);
  
  fileReceiver = null;
}

function addFileMessage(file, type, complete) {
  const messageEl = document.createElement('div');
  messageEl.className = `message ${type}`;
  messageEl.id = `file-${type}-${Date.now()}`;
  
  const progress = file.receivedSize ? Math.round((file.receivedSize / file.size) * 100) : 0;
  
  messageEl.innerHTML = `
    <div class="file-message">
      <span class="file-icon">${getFileIcon(file.name)}</span>
      <div class="file-info">
        <div class="file-name-text">${file.name}</div>
        <div class="file-size">${formatFileSize(file.size)} ${!complete ? `(${progress}%)` : ''}</div>
        ${!complete ? '<div class="progress-bar"><div class="progress-fill" style="width: ' + progress + '%"></div></div>' : ''}
      </div>
      ${complete ? '<button class="download-btn" onclick="downloadFile(\'' + file.url + '\', \'' + file.name.replace(/'/g, "\\'") + '\')">下载</button>' : ''}
    </div>
  `;
  
  elements.messages.appendChild(messageEl);
  elements.messages.scrollTop = elements.messages.scrollHeight;
}

function updateFileProgress(filename, progress, type) {
  const messages = elements.messages.querySelectorAll('.message.' + type);
  for (const msg of messages) {
    const nameEl = msg.querySelector('.file-name-text');
    if (nameEl && nameEl.textContent === filename) {
      const progressFill = msg.querySelector('.progress-fill');
      const sizeEl = msg.querySelector('.file-size');
      if (progressFill) {
        progressFill.style.width = progress + '%';
      }
      if (sizeEl) {
        const sizeText = sizeEl.textContent.split(' ')[0];
        sizeEl.textContent = `${sizeText} (${progress}%)`;
      }
      break;
    }
  }
}

function updateFileMessage(file, type, complete) {
  const messages = elements.messages.querySelectorAll('.message.' + type);
  for (const msg of messages) {
    const nameEl = msg.querySelector('.file-name-text');
    if (nameEl && nameEl.textContent === file.name) {
      const fileInfo = msg.querySelector('.file-info');
      const sizeEl = fileInfo.querySelector('.file-size');
      sizeEl.textContent = formatFileSize(file.size);
      
      const progressBar = fileInfo.querySelector('.progress-bar');
      if (progressBar) {
        progressBar.remove();
      }
      
      const downloadBtn = document.createElement('button');
      downloadBtn.className = 'download-btn';
      downloadBtn.textContent = '下载';
      downloadBtn.onclick = () => downloadFile(file.url, file.name);
      msg.querySelector('.file-message').appendChild(downloadBtn);
      break;
    }
  }
}

window.downloadFile = function(url, filename) {
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
};

async function sendFile(file) {
  if (!dataChannel || dataChannel.readyState !== 'open') {
    alert('数据通道未连接');
    return;
  }

  elements.sendFileBtn.disabled = true;
  fileSender = {
    file: file,
    offset: 0,
    chunkIndex: 0,
    totalChunks: Math.ceil(file.size / CHUNK_SIZE)
  };

  addFileMessage({
    name: file.name,
    size: file.size,
    type: file.type,
    receivedSize: 0
  }, 'local', false);

  dataChannel.send(JSON.stringify({
    type: 'file-info',
    name: file.name,
    size: file.size,
    type: file.type
  }));

  await new Promise(resolve => setTimeout(resolve, 100));
  await sendFileChunks();
}

async function sendFileChunks() {
  const { file, totalChunks } = fileSender;
  const reader = new FileReader();
  
  function readChunk() {
    return new Promise((resolve, reject) => {
      const start = fileSender.offset;
      const end = Math.min(start + CHUNK_SIZE, file.size);
      const blob = file.slice(start, end);
      
      reader.onload = (e) => {
        const arrayBuffer = e.target.result;
        const base64 = btoa(String.fromCharCode(...new Uint8Array(arrayBuffer)));
        
        dataChannel.send(JSON.stringify({
          type: 'file-chunk',
          data: base64
        }));
        
        fileSender.offset = end;
        fileSender.chunkIndex++;
        
        const progress = Math.round((fileSender.chunkIndex / totalChunks) * 100);
        updateFileProgress(file.name, progress, 'local');
        
        resolve();
      };
      
      reader.onerror = reject;
      reader.readAsArrayBuffer(blob);
    });
  }

  while (fileSender.offset < file.size) {
    await readChunk();
    await new Promise(resolve => setTimeout(resolve, 10));
  }

  dataChannel.send(JSON.stringify({ type: 'file-complete' }));
  
  const blob = new Blob([file], { type: file.type });
  const url = URL.createObjectURL(blob);
  updateFileMessage({
    name: file.name,
    size: file.size,
    url: url
  }, 'local', true);
  
  addSystemMessage(`文件发送完成: ${file.name}`);
  console.log('文件发送完成:', file.name);
  
  elements.fileInput.value = '';
  elements.fileName.textContent = '';
  selectedFile = null;
  fileSender = null;
  elements.sendFileBtn.disabled = false;
}

async function createOffer() {
  await createPeerConnection();
  
  dataChannel = peerConnection.createDataChannel('chat', {
    ordered: true,
    maxRetransmits: 3
  });
  setupDataChannel();

  try {
    const offer = await peerConnection.createOffer({
      offerToReceiveAudio: false,
      offerToReceiveVideo: false,
      iceRestart: false
    });
    await peerConnection.setLocalDescription(offer);
    
    ws.send(JSON.stringify({
      type: 'offer',
      sdp: offer
    }));
    console.log('发送Offer');
  } catch (error) {
    console.error('创建Offer失败:', error);
  }
}

async function handleOffer(sdp) {
  await createPeerConnection();
  try {
    await peerConnection.setRemoteDescription(new RTCSessionDescription(sdp));
    console.log('设置远程描述成功');
    
    const answer = await peerConnection.createAnswer();
    await peerConnection.setLocalDescription(answer);
    
    ws.send(JSON.stringify({
      type: 'answer',
      sdp: answer
    }));
    console.log('发送Answer');
  } catch (error) {
    console.error('处理Offer失败:', error);
  }
}

async function handleAnswer(sdp) {
  try {
    await peerConnection.setRemoteDescription(new RTCSessionDescription(sdp));
    console.log('设置Answer成功');
  } catch (error) {
    console.error('处理Answer失败:', error);
  }
}

async function handleIceCandidate(candidate) {
  if (peerConnection && candidate) {
    try {
      await peerConnection.addIceCandidate(new RTCIceCandidate(candidate));
    } catch (error) {
      console.warn('添加ICE候选失败:', error);
    }
  }
}

function handleUserLeft() {
  updateStatus('对方已离开', 'disconnected');
  disableChat();
  addSystemMessage('对方已离开房间');
  cleanupConnection();
}

function cleanupConnection() {
  clearTimeouts();
  if (dataChannel) {
    try {
      dataChannel.close();
    } catch (e) {}
  }
  if (peerConnection) {
    try {
      peerConnection.close();
    } catch (e) {}
  }
  dataChannel = null;
  peerConnection = null;
  selectedFile = null;
  fileReceiver = null;
  fileSender = null;
  retryCount = 0;
  if (elements.fileInput) {
    elements.fileInput.value = '';
    elements.fileName.textContent = '';
  }
}

function clearTimeouts() {
  if (iceGatheringTimeout) {
    clearTimeout(iceGatheringTimeout);
    iceGatheringTimeout = null;
  }
  if (connectionTimeout) {
    clearTimeout(connectionTimeout);
    connectionTimeout = null;
  }
}

function showRoom(roomId) {
  elements.currentRoomId.textContent = roomId;
  elements.lobby.classList.remove('active');
  elements.room.classList.add('active');
  elements.lobbyError.textContent = '';
  clearMessages();
}

function showLobby() {
  elements.lobby.classList.add('active');
  elements.room.classList.remove('active');
  disableChat();
}

function updateStatus(text, type) {
  elements.status.textContent = text;
  elements.status.className = `status ${type}`;
}

function enableChat() {
  elements.messageInput.disabled = false;
  elements.sendBtn.disabled = false;
  elements.fileInput.disabled = false;
  elements.fileLabel.classList.remove('disabled');
}

function disableChat() {
  elements.messageInput.disabled = true;
  elements.sendBtn.disabled = true;
  elements.fileInput.disabled = true;
  elements.fileLabel.classList.add('disabled');
  elements.sendFileBtn.disabled = true;
}

function addMessage(text, type) {
  const messageEl = document.createElement('div');
  messageEl.className = `message ${type}`;
  messageEl.textContent = text;
  elements.messages.appendChild(messageEl);
  elements.messages.scrollTop = elements.messages.scrollHeight;
}

function addSystemMessage(text) {
  const messageEl = document.createElement('div');
  messageEl.className = 'message system';
  messageEl.textContent = text;
  elements.messages.appendChild(messageEl);
  elements.messages.scrollTop = elements.messages.scrollHeight;
}

function clearMessages() {
  elements.messages.innerHTML = '';
}

function showLobbyError(text) {
  elements.lobbyError.textContent = text;
}

function sendMessage() {
  const text = elements.messageInput.value.trim();
  if (text && dataChannel && dataChannel.readyState === 'open') {
    dataChannel.send(JSON.stringify({
      type: 'text',
      content: text
    }));
    addMessage(text, 'local');
    elements.messageInput.value = '';
  }
}

function leaveRoom() {
  cleanupConnection();
  if (ws) {
    ws.close();
  }
  isInitiator = false;
  showLobby();
  initWebSocket();
}

elements.createRoomBtn.addEventListener('click', () => {
  if (!ws || ws.readyState !== WebSocket.OPEN) {
    initWebSocket();
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'create-room' }));
    };
  } else {
    ws.send(JSON.stringify({ type: 'create-room' }));
  }
});

elements.joinRoomBtn.addEventListener('click', () => {
  const roomId = elements.roomIdInput.value.trim().toUpperCase();
  if (!roomId) {
    showLobbyError('请输入房间ID');
    return;
  }
  
  if (!ws || ws.readyState !== WebSocket.OPEN) {
    initWebSocket();
    ws.onopen = () => {
      ws.send(JSON.stringify({ type: 'join-room', roomId }));
    };
  } else {
    ws.send(JSON.stringify({ type: 'join-room', roomId }));
  }
});

elements.sendBtn.addEventListener('click', sendMessage);

elements.messageInput.addEventListener('keypress', (e) => {
  if (e.key === 'Enter') {
    sendMessage();
  }
});

elements.leaveBtn.addEventListener('click', leaveRoom);

elements.fileInput.addEventListener('change', (e) => {
  const file = e.target.files[0];
  if (file) {
    selectedFile = file;
    elements.fileName.textContent = `${file.name} (${formatFileSize(file.size)})`;
    elements.sendFileBtn.disabled = false;
  } else {
    selectedFile = null;
    elements.fileName.textContent = '';
    elements.sendFileBtn.disabled = true;
  }
});

elements.sendFileBtn.addEventListener('click', () => {
  if (selectedFile) {
    sendFile(selectedFile);
  }
});

(async function init() {
  await fetchIceConfig();
  initWebSocket();
})();
