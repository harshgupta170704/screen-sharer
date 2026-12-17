#!/usr/bin/env python3
import io, os, sys, time, base64, threading, argparse, tempfile, queue, json
from flask import Flask, Response, request, jsonify, render_template_string, abort
import mss, mss.tools
from PIL import Image
try:
    from openai import OpenAI
    OPENAI_CLIENT = OpenAI(api_key=os.environ.get("OPENAI_API_KEY", ""))
except Exception:
    OPENAI_CLIENT = None
try:
    import keyboard
except Exception:
    keyboard = None

app = Flask(__name__)

# Config
KILL_SECRET = os.environ.get("SCREEN_SHARE_KILL_SECRET", "changeme123")
DEFAULT_PROMPT = "Please analyze these screenshots and answer in Markdown. Include code blocks and math where helpful."
FRAME_QUALITY = 60
FPS = 12
LAST_FRAME = {"jpg": None, "ts": None}
SESSIONS = {}
SESSION_LOCK = threading.Lock()

# Capture loop
def capture_once(sct):
    """Grab the primary monitor using an existing mss instance."""
    mon = sct.monitors[1]
    img = sct.grab(mon)
    frame = Image.frombytes("RGB", img.size, img.bgra, "raw", "BGRX")
    buf = io.BytesIO()
    frame.save(buf, format="JPEG", quality=FRAME_QUALITY)
    return buf.getvalue()

def capture_loop(interval=1.0 / max(1, FPS)):
    sct = None
    error_count = 0
    while True:
        try:
            # Create / recreate the mss instance (keep it alive across frames)
            if sct is None:
                sct = mss.mss()
                print(f"[capture] mss initialised – monitors: {sct.monitors}", flush=True)
            jpg = capture_once(sct)
            LAST_FRAME["jpg"] = jpg
            LAST_FRAME["ts"] = time.time()
            error_count = 0          # reset on success
        except Exception as e:
            error_count += 1
            if error_count <= 5 or error_count % 100 == 0:
                print(f"[capture] ERROR #{error_count}: {e}", file=sys.stderr, flush=True)
            # Tear down and retry with a fresh instance next iteration
            try:
                sct.close()
            except Exception:
                pass
            sct = None
            time.sleep(1)            # back off on error
            continue
        time.sleep(interval)

# SSE session queue helper
def get_session_queue(sid):
    if not sid:
        sid = "_unknown"
    with SESSION_LOCK:
        q = SESSIONS.get(sid)
        if not q:
            q = queue.Queue()
            SESSIONS[sid] = q
        return q

def stream_to_session(sid, prompt, images_dataurls, history=None):
    q = get_session_queue(sid)
    def putchunk(text):
        if text is None:
            return
        q.put(str(text))
    def finish():
        q.put("[DONE]")
        
    # Clear any previous, unfinished streams for this session
    with SESSION_LOCK:
        try:
            while not q.empty():
                q.get_nowait()
        except Exception:
            pass # Ignore errors during cleanup

    if OPENAI_CLIENT and os.getenv("OPENAI_API_KEY"):
        def worker():
            try:
                # 1. Start with the provided chat history (now fully formatted by JS)
                messages = history or [] 

                # 2. Prepare the new user message with text and images
                new_message_content = []
                
                # Add the text part first
                new_message_content.append({"type": "text", "text": prompt})
                
                # Add all image parts
                for dataurl in (images_dataurls or []):
                    new_message_content.append(
                        {"type": "image_url", "image_url": {"url": dataurl}}
                    )

                # 3. Append the complete new message to the history
                messages.append({
                    "role": "user",
                    "content": new_message_content
                })

                # 4. Make the API call
                stream = OPENAI_CLIENT.chat.completions.create(
                    model=os.getenv("PREFERRED_MODEL", "gpt-4o-mini"),
                    messages=messages,
                    stream=True
                )
                for event in stream:
                    try:
                        delta = event.choices[0].delta
                        txt = getattr(delta, "content", None)
                    except Exception:
                        txt = None
                    if txt:
                        putchunk(txt)
            except Exception as e:
                putchunk(f"\n\n(Error: {e})")
            finally:
                finish()
        threading.Thread(target=worker, daemon=True).start()
    else:
        def worker_mock():
            text = ("This is a mocked streamed response. It demonstrates token-by-token "
                            "delivery, includes a Python example and a math formula.\n\n"
                            "```python\nfor i in range(3):\n    print(i)\n```\n\n"
                            "$$E = mc^2$$\n")
            for i in range(0, len(text), 6):
                putchunk(text[i:i+6])
                time.sleep(0.08)
            finish()
        threading.Thread(target=worker_mock, daemon=True).start()

@app.route("/")
def index():
    template = """
<!doctype html>
<html>
<head>
<meta charset="utf-8"/>
<title>Screen Share + AI Chat</title>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/styles/github-dark.min.css">
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/katex@0.16.9/dist/katex.min.css">
<style>
:root{
  --bg:#0a0e1a;
  --panel:#111827;
  --panel-light:#1f2937;
  --border:#374151;
  --text:#e5e7eb;
  --text-muted:#9ca3af;
  --accent:#3b82f6;
  --accent-hover:#2563eb;
  --success:#10b981;
  --danger:#ef4444;
  --user-bg:#1e3a5f;
  --ai-bg:#1a2332;
  --sidebar-width: 280px;
}

* { box-sizing:border-box; }
html,body{height:100%;margin:0;font-family:'Inter',ui-sans-serif,system-ui,-apple-system,sans-serif;overflow:hidden}
body{display:flex;background:var(--bg);color:var(--text)}

/* Sidebar for chat history */
.sidebar{
  width:var(--sidebar-width);
  min-width:240px;
  max-width:400px;
  background:var(--panel);
  border-right:2px solid var(--border);
  display:flex;
  flex-direction:column;
  position:relative;
}

.sidebar-header{
  padding:16px;
  border-bottom:1px solid var(--border);
  display:flex;
  align-items:center;
  justify-content:space-between;
}

.sidebar-header h3{
  margin:0;
  font-size:16px;
  font-weight:600;
  color:var(--text);
}

.sidebar-content{
  flex:1;
  overflow-y:auto;
  padding:8px;
}

.sidebar-content::-webkit-scrollbar{width:6px}
.sidebar-content::-webkit-scrollbar-track{background:var(--panel-light)}
.sidebar-content::-webkit-scrollbar-thumb{background:var(--border);border-radius:3px}

.chat-history-item{
  padding:12px;
  margin-bottom:8px;
  background:var(--panel-light);
  border-radius:8px;
  cursor:pointer;
  transition:all 0.2s;
  border:2px solid transparent;
}

.chat-history-item:hover{
  background:#2d3748;
  border-color:var(--accent);
}

.chat-history-item.active{
  background:#2d3748;
  border-color:var(--accent);
}

.chat-history-item-title{
  font-size:14px;
  font-weight:500;
  color:var(--text);
  margin-bottom:4px;
  overflow:hidden;
  text-overflow:ellipsis;
  white-space:nowrap;
}

.chat-history-item-meta{
  font-size:12px;
  color:var(--text-muted);
  display:flex;
  justify-content:space-between;
  align-items:center;
}

.chat-history-empty{
  text-align:center;
  padding:40px 20px;
  color:var(--text-muted);
  font-size:14px;
}

.sidebar-actions{
  padding:12px;
  border-top:1px solid var(--border);
}

.sidebar-resize-handle{
  position:absolute;
  right:0;
  top:0;
  bottom:0;
  width:6px;
  cursor:col-resize;
  background:transparent;
  transition:background 0.2s;
}

.sidebar-resize-handle:hover,.sidebar-resize-handle.dragging{
  background:var(--accent);
}

/* Main content area */
.main-content{
  flex:1;
  display:flex;
  min-width:0;
}

/* Left panel - screen */
.left{flex:1;padding:16px;display:flex;flex-direction:column;gap:12px;min-width:400px}

/* Right panel - chat */
.right{width:480px;min-width:320px;max-width:800px;border-left:2px solid var(--border);padding:16px;display:flex;flex-direction:column;position:relative}

.resize-handle{
  position:absolute;
  left:0;
  top:0;
  bottom:0;
  width:6px;
  cursor:col-resize;
  background:transparent;
  transition:background 0.2s;
}
.resize-handle:hover,.resize-handle.dragging{background:var(--accent)}

/* Header */
.header{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.header h3{margin:0;font-size:18px;font-weight:600;color:var(--text)}
.badge{padding:4px 10px;border-radius:12px;font-size:11px;font-weight:500;background:var(--panel-light);color:var(--text-muted)}

/* Video feed */
#live{width:100%;flex:1;background:#000;border-radius:12px;object-fit:contain;border:2px solid var(--border);box-shadow:0 4px 6px rgba(0,0,0,0.3)}

/* Controls */
.controls{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
button{
  background:var(--accent);
  border:none;
  color:#fff;
  padding:10px 16px;
  border-radius:8px;
  cursor:pointer;
  font-size:14px;
  font-weight:500;
  transition:all 0.2s;
  display:inline-flex;
  align-items:center;
  gap:6px;
}
button:hover{background:var(--accent-hover);transform:translateY(-1px);box-shadow:0 4px 12px rgba(59,130,246,0.4)}
button:active{transform:translateY(0)}
button.secondary{background:var(--panel-light);color:var(--text)}
button.secondary:hover{background:#374151}
button.danger{background:var(--danger)}
button.danger:hover{background:#dc2626}
button.success{background:var(--success)}
button:disabled{opacity:0.5;cursor:not-allowed;transform:none}

.status{margin-left:auto;font-size:11px;color:var(--text-muted);display:flex;align-items:center;gap:8px}
.status-dot{width:8px;height:8px;border-radius:50%;background:var(--success);animation:pulse 2s ease-in-out infinite}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:0.5}}

/* Thumbnails */
.thumbs-section{background:var(--panel);padding:12px;border-radius:12px;border:1px solid var(--border)}
.thumbs-header{display:flex;justify-content:space-between;align-items:center;margin-bottom:8px}
.thumbs-header h4{margin:0;font-size:14px;font-weight:600;color:var(--text-muted)}
.thumb-wrap{display:flex;flex-wrap:wrap;gap:8px;max-height:180px;overflow-y:auto}
.thumb-wrap::-webkit-scrollbar{width:6px}
.thumb-wrap::-webkit-scrollbar-track{background:var(--panel-light);border-radius:3px}
.thumb-wrap::-webkit-scrollbar-thumb{background:var(--border);border-radius:3px}
.thumb{
  width:100px;
  height:66px;
  object-fit:cover;
  border-radius:8px;
  border:2px solid var(--border);
  cursor:pointer;
  transition:all 0.2s;
  position:relative;
}
.thumb:hover{border-color:var(--accent);transform:scale(1.05);box-shadow:0 4px 12px rgba(59,130,246,0.3)}
.thumb-empty{color:var(--text-muted);font-size:13px;padding:20px;text-align:center}

/* Chat */
.chat-container{flex:1;display:flex;flex-direction:column;gap:12px;min-height:0}
.chat{
  flex:1;
  overflow-y:auto;
  background:var(--panel);
  padding:16px;
  border-radius:12px;
  border:1px solid var(--border);
  display:flex;
  flex-direction:column;
  gap:12px;
}
.chat::-webkit-scrollbar{width:8px}
.chat::-webkit-scrollbar-track{background:var(--panel-light);border-radius:4px}
.chat::-webkit-scrollbar-thumb{background:var(--border);border-radius:4px}
.chat::-webkit-scrollbar-thumb:hover{background:#4b5563}

.message{
  padding:12px 16px;
  border-radius:12px;
  line-height:1.6;
  animation:slideIn 0.3s ease-out;
  max-width:95%;
}
@keyframes slideIn{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:translateY(0)}}
.user{background:var(--user-bg);color:#e0f2fe;align-self:flex-end;border-bottom-right-radius:4px}
.ai{background:var(--ai-bg);color:var(--text);align-self:flex-start;border-bottom-left-radius:4px}

/* ** START CSS FIX: Styles for chat images ** */
.message-images {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 8px; /* Space between images and text */
}
.chat-thumb {
  width: 64px;
  height: 48px;
  object-fit: cover;
  border-radius: 4px;
  border: 1px solid var(--border);
}
/* ** END CSS FIX ** */

/* Enhanced code block styling */
.message pre{
  background:#1a1f2e;
  padding:0;
  border-radius:8px;
  overflow:hidden;
  margin:12px 0;
  border:1px solid #2d3748;
}

.code-block-header{
  background:#0f1419;
  padding:8px 12px;
  border-bottom:1px solid #2d3748;
  display:flex;
  justify-content:space-between;
  align-items:center;
  font-size:12px;
  color:var(--text-muted);
}

.code-block-lang{
  font-weight:600;
  color:var(--accent);
  text-transform:uppercase;
}

.code-block-copy{
  background:transparent;
  border:1px solid var(--border);
  color:var(--text-muted);
  padding:4px 8px;
  border-radius:4px;
  cursor:pointer;
  font-size:11px;
  transition:all 0.2s;
}

.code-block-copy:hover{
  background:var(--panel-light);
  color:var(--text);
  border-color:var(--accent);
}

.message pre code{
  display:block;
  padding:16px;
  overflow-x:auto;
  font-family:'Fira Code','Consolas','Monaco',monospace;
  font-size:13px;
  line-height:1.5;
}

/* Math styling */
.katex-display{
  margin:16px 0;
  overflow-x:auto;
  overflow-y:hidden;
}

.message p{margin:8px 0}
.message p:first-child{margin-top:0}
.message p:last-child{margin-bottom:0}
.message-time{font-size:11px;color:var(--text-muted);margin-top:6px;opacity:0.7}

.chat-empty{color:var(--text-muted);text-align:center;padding:40px;font-size:14px}

/* Compose area */
.compose-area{display:flex;flex-direction:column;gap:10px}
textarea{
  width:100%;
  height:100px;
  border-radius:10px;
  padding:12px;
  border:2px solid var(--border);
  background:var(--panel);
  color:var(--text);
  resize:vertical;
  font-family:inherit;
  font-size:14px;
  transition:border-color 0.2s;
}
textarea:focus{outline:none;border-color:var(--accent)}
.compose-actions{display:flex;gap:8px;align-items:center}
.loading-indicator{
  display:flex;
  align-items:center;
  gap:8px;
  color:var(--accent);
  font-size:13px;
  margin-left:auto;
}
.spinner{
  width:16px;
  height:16px;
  border:2px solid var(--border);
  border-top-color:var(--accent);
  border-radius:50%;
  animation:spin 0.8s linear infinite;
}
@keyframes spin{to{transform:rotate(360deg)}}

/* History section */
.history-section{margin-top:16px;background:var(--panel);padding:12px;border-radius:12px;border:1px solid var(--border)}
.history-header{display:flex;justify-content:space-between;align-items:center;margin-bottom:8px}
.history-header h4{margin:0;font-size:13px;font-weight:600;color:var(--text-muted)}
.history-stats{font-size:12px;color:var(--text-muted)}
.history-list{max-height:120px;overflow-y:auto;font-size:12px;line-height:1.8;color:var(--text-muted)}
.history-list::-webkit-scrollbar{width:6px}
.history-list::-webkit-scrollbar-track{background:var(--panel-light);border-radius:3px}
.history-list::-webkit-scrollbar-thumb{background:var(--border);border-radius:3px}

/* Icons */
.icon{display:inline-block;width:16px;text-align:center}

/* Responsive */
@media(max-width:1400px){
  .sidebar{display:none}
}

@media(max-width:1024px){
  .main-content{flex-direction:column}
  .left{min-width:unset;max-height:50vh}
  .right{width:100%;max-width:100%;border-left:none;border-top:2px solid var(--border)}
  .resize-handle{display:none}
}
</style>
</head>
<body>
<div class="sidebar">
  <div class="sidebar-resize-handle" id="sidebarResizeHandle"></div>
  
  <div class="sidebar-header">
    <h3>💬 Chat History</h3>
  </div>
  
  <div class="sidebar-content" id="chatHistoryList">
    <div class="chat-history-empty">No chat sessions yet</div>
  </div>
  
  <div class="sidebar-actions">
    <button id="newChatBtn" class="success" style="width:100%">
      <span class="icon">➕</span> New Chat
    </button>
  </div>
</div>

<div class="main-content">
  <div class="left">
    <div class="header">
      <h3>🖥️ Live Screen</h3>
      <div class="status">
        <span class="status-dot"></span>
        <span id="fps">--</span> FPS
      </div>
    </div>
    
    <img id="live" src="/mjpeg_stream" />
    
    <div class="controls">
      <button id="captureBtn"><span class="icon">📸</span> Capture</button>
      <button id="accBtn" class="success"><span class="icon">➕</span> Add to Queue</button>
      <button id="clearBtn" class="secondary"><span class="icon">🗑️</span> Clear Queue</button>
      <button id="killBtn" class="danger" title="Emergency stop"><span class="icon">⚠️</span> Kill Server</button>
    </div>
    
    <div class="thumbs-section">
      <div class="thumbs-header">
        <h4>📋 Screenshot Queue (<span id="thumbCount">0</span>)</h4>
        <span style="font-size:12px;color:var(--text-muted)">Click to remove</span>
      </div>
      <div class="thumb-wrap" id="thumbs">
        <div class="thumb-empty">No screenshots queued</div>
      </div>
    </div>
  </div>

  <div class="right">
    <div class="resize-handle" id="resizeHandle"></div>
    
    <div class="header">
      <h3>💬 AI Chat</h3>
      <span class="badge" id="modelBadge">GPT-4o-mini</span>
    </div>
    
    <div class="chat-container">
      <div class="chat" id="chat">
        <div class="chat-empty">Start a conversation by capturing screenshots and sending a prompt...</div>
      </div>
      
      <div class="compose-area">
        <textarea id="prompt" placeholder="Enter your prompt here...">{{ DEFAULT_PROMPT }}</textarea>
        <div class="compose-actions">
          <button id="streamBtn" class="success"><span class="icon">🚀</span> Stream Reply</button>
          <button id="onceBtn" class="secondary"><span class="icon">📤</span> Send Once</button>
          <button id="clearChatBtn" class="secondary"><span class="icon">🔄</span> Clear Chat</button>
          <div id="loading" class="loading-indicator" style="display:none">
            <div class="spinner"></div>
            <span>Streaming...</span>
          </div>
        </div>
      </div>
    </div>
    
    <div class="history-section">
      <div class="history-header">
        <h4>📊 Session Stats</h4>
        <span class="history-stats"><span id="msgCount">0</span> messages</span>
      </div>
      <div class="history-list" id="historyList">No history yet</div>
    </div>
  </div>
</div>

<script src="https://cdn.jsdelivr.net/npm/marked/marked.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/python.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/cpp.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/c.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/java.min.js"></script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/languages/javascript.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/katex@0.16.9/dist/katex.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/katex@0.16.9/dist/contrib/auto-render.min.js"></script>

<script>
// Session management
const SID_KEY = 'ss_sid_v1';
let sid = localStorage.getItem(SID_KEY);
if(!sid){ 
  sid = Date.now().toString(36)+'-'+Math.random().toString(36).slice(2,8); 
  localStorage.setItem(SID_KEY,sid); 
}

// DOM elements
const chatEl = document.getElementById('chat');
const promptEl = document.getElementById('prompt');
const thumbsEl = document.getElementById('thumbs');
const loadingEl = document.getElementById('loading');
const fpsEl = document.getElementById('fps');
const thumbCountEl = document.getElementById('thumbCount');
const msgCountEl = document.getElementById('msgCount');
const historyListEl = document.getElementById('historyList');
const chatHistoryListEl = document.getElementById('chatHistoryList');

// State
let accumulated = JSON.parse(localStorage.getItem('ss_acc') || '[]');
let allChats = JSON.parse(localStorage.getItem('ss_all_chats') || '[]');
let currentChatId = localStorage.getItem('ss_current_chat') || null;
let isStreaming = false;

// Clean up unfinished streams from previous sessions on page load
allChats.forEach(chat => {
  if (chat.messages) {
    chat.messages.forEach(message => {
      if (message._streaming) {
        message._streaming = false;
      }
    });
  }
});

// Chat session management
function getCurrentChat() {
  if (!currentChatId) return null;
  return allChats.find(c => c.id === currentChatId);
}

// ** START JS FIX 1: Update getFormattedHistory to include past images **
function getFormattedHistory() {
  const currentChat = getCurrentChat();
  if (!currentChat || !currentChat.messages) {
    return [];
  }
  
  // Translate from our storage format to OpenAI format
  return currentChat.messages.map(msg => {
    if (msg.role === 'user') {
      // Create a content array for the user message
      let content = [{ type: "text", text: msg.text || "" }];
      
      // Add any images that were part of this user message
      if (msg.images && msg.images.length > 0) {
        msg.images.forEach(imgData => {
          content.push({ type: "image_url", image_url: { url: imgData } });
        });
      }
      return {"role": "user", "content": content};
    }
    
    if (msg.role === 'ai' && msg.reply) {
      // AI message content is just a string
      return {"role": "assistant", "content": msg.reply};
    }
    return null;
  }).filter(Boolean); // Remove any nulls
}
// ** END JS FIX 1 **

function saveAllChats() {
  localStorage.setItem('ss_all_chats', JSON.stringify(allChats));
  renderChatHistory();
}

function createNewChat() {
  const chatId = 'chat_' + Date.now() + '_' + Math.random().toString(36).slice(2, 8);
  const newChat = {
    id: chatId,
    title: 'New Chat',
    messages: [],
    createdAt: Date.now(),
    updatedAt: Date.now()
  };
  allChats.unshift(newChat);
  currentChatId = chatId;
  localStorage.setItem('ss_current_chat', currentChatId);
  saveAllChats();
  renderChat();
}

function switchToChat(chatId) {
  currentChatId = chatId;
  localStorage.setItem('ss_current_chat', currentChatId);
  renderChat();
  renderChatHistory();
}

function deleteChat(chatId) {
  allChats = allChats.filter(c => c.id !== chatId);
  if (currentChatId === chatId) {
    currentChatId = allChats.length > 0 ? allChats[0].id : null;
    localStorage.setItem('ss_current_chat', currentChatId);
  }
  saveAllChats();
  renderChat();
}

function renderChatHistory() {
  if (allChats.length === 0) {
    chatHistoryListEl.innerHTML = '<div class="chat-history-empty">No chat sessions yet</div>';
    return;
  }
  
  chatHistoryListEl.innerHTML = '';
  allChats.forEach(chat => {
    const div = document.createElement('div');
    div.className = 'chat-history-item';
    if (chat.id === currentChatId) {
      div.classList.add('active');
    }
    
    const title = chat.title || 'Untitled Chat';
    const msgCount = chat.messages.length;
    const date = new Date(chat.updatedAt).toLocaleDateString();
    
    div.innerHTML = `
      <div class="chat-history-item-title">${title}</div>
      <div class="chat-history-item-meta">
        <span>${msgCount} msgs</span>
        <span>${date}</span>
      </div>
    `;
    
    div.onclick = (e) => {
      if (e.target.classList.contains('delete-btn')) return;
      switchToChat(chat.id);
    };
    
    chatHistoryListEl.appendChild(div);
  });
}

// Thumbnail management
function renderThumbs(){
  thumbsEl.innerHTML = '';
  thumbCountEl.textContent = accumulated.length;
  
  if(accumulated.length === 0){
    thumbsEl.innerHTML = '<div class="thumb-empty">No screenshots queued</div>';
    return;
  }
  
  accumulated.forEach((d,i)=>{
    const img = document.createElement('img');
    img.src = d;
    img.className = 'thumb';
    img.title = 'Click to remove';
    img.onclick = ()=>{ 
      accumulated.splice(i,1); 
      saveAcc(); 
    };
    thumbsEl.appendChild(img);
  });
}

function saveAcc(){ 
  localStorage.setItem('ss_acc', JSON.stringify(accumulated)); 
  renderThumbs(); 
}

// Enhanced markdown rendering with code blocks
function renderMarkdownWithCodeBlocks(markdown) {
  // Use marked.js to convert Markdown to HTML
  let html = marked.parse(markdown || ''); // Add fallback for undefined
  
  // Wrap code blocks with headers for styling and copy button
  html = html.replace(/<pre><code class="language-(\w+)">([\s\S]*?)<\/code><\/pre>/g, 
    (match, lang, code) => {
      // marked.js already escapes the code within <code>.
      return `
        <pre>
          <div class="code-block-header">
            <span class="code-block-lang">${lang}</span>
            <button class="code-block-copy" onclick="copyCode(this)">Copy</button>
          </div>
          <code class="language-${lang}">${code}</code>
        </pre>
      `;
    }
  );
  
  return html;
}

// Copy code function
window.copyCode = function(btn) {
  const pre = btn.closest('pre');
  const code = pre.querySelector('code');
  // Use textContent to get the un-highlighted, raw code text
  const text = code.textContent; 
  
  navigator.clipboard.writeText(text).then(() => {
    const originalText = btn.textContent;
    btn.textContent = 'Copied!';
    btn.style.background = 'var(--success)';
    btn.style.color = '#fff';
    setTimeout(() => {
      btn.textContent = originalText;
      btn.style.background = '';
      btn.style.color = '';
    }, 2000);
  });
};

// ** START JS FIX 2: Update renderChat to show images **
function renderChat(){
  const currentChat = getCurrentChat();
  chatEl.innerHTML = '';
  
  if(!currentChat || !currentChat.messages || currentChat.messages.length === 0){
    chatEl.innerHTML = '<div class="chat-empty">Start a conversation by capturing screenshots and sending a prompt...</div>';
    updateStats();
    return;
  }
  
  currentChat.messages.forEach(item=>{
    const div = document.createElement('div');
    div.className = 'message ' + (item.role === 'user' ? 'user':'ai');
    
    if (item._streaming) {
        div.id = 'streaming-message';
    }
    
    // 1. Build Image HTML if it's a user message with images
    let imagesHtml = '';
    if (item.role === 'user' && item.images && item.images.length > 0) {
      imagesHtml = '<div class="message-images">';
      item.images.forEach(imgData => {
        imagesHtml += `<img src="${imgData}" class="chat-thumb">`;
      });
      imagesHtml += '</div>';
    }
    
    // 2. Build Content HTML (streaming or static)
    // ** REVERTED to simple .innerText logic for streaming **
    const content = (item._streaming && item.role === 'ai') 
                        ? (item.reply || '').replace(/</g, "&lt;").replace(/>/g, "&gt;") // Escape raw text
                        : renderMarkdownWithCodeBlocks(item.text || item.reply || '');
    
    const contentHtml = (item._streaming && item.role === 'ai') 
                            ? `<div id="streaming-content">${content}</div>`
                            : content;

    // 3. Build Time HTML
    const timeHtml = item.timestamp ? `<div class="message-time">${new Date(item.timestamp).toLocaleTimeString()}</div>` : '';

    // 4. Assemble the message
    div.innerHTML = imagesHtml + contentHtml + timeHtml;
    chatEl.appendChild(div);
  });
  
  chatEl.scrollTop = chatEl.scrollHeight;
  
  // Syntax highlighting and Math rendering
  document.querySelectorAll(".message:not(#streaming-message) pre code").forEach(block => {
    try {
      hljs.highlightElement(block);
    } catch(e) { /* Ignore errors on partial render */ }
  });
  
  try {
    renderMathInElement(document.querySelector(".chat"), {
      delimiters: [
        {left: '$$', right: '$$', display: true},
        {left: '$', right: '$', display: false},
        {left: '\\[', right: '\\]', display: true},
        {left: '\\(', right: '\\)', display: false}
      ],
      throwOnError: false,
      ignoreClasses: ['streaming-message', 'streaming-content'] 
    });
  } catch(e) { /* Ignore errors on partial render */ }
  
  updateStats();
}
// ** END JS FIX 2 **

function updateStats(){
  const currentChat = getCurrentChat();
  if (!currentChat) {
    msgCountEl.textContent = '0';
    historyListEl.innerHTML = '<div style="padding:8px">No active chat</div>';
    return;
  }
  
  const messages = currentChat.messages || [];
  msgCountEl.textContent = messages.length;
  
  const userMsgs = messages.filter(m => m.role === 'user').length;
  const aiMsgs = messages.filter(m => m.role === 'ai').length;
  
  // ** START JS FIX 3: Update stats to count images properly **
  const totalImages = messages.reduce((sum, m) => sum + (m.images ? m.images.length : 0), 0);
  
  historyListEl.innerHTML = `
    <div style="padding:8px">
      👤 User messages: ${userMsgs}<br>
      🤖 AI messages: ${aiMsgs}<br>
      📸 Screenshots used: ${totalImages}<br>
      💾 Storage: ${(JSON.stringify(messages).length / 1024).toFixed(1)} KB
    </div>
  `;
  // ** END JS FIX 3 **
}

function appendMessage(entry){
  const currentChat = getCurrentChat();
  if (!currentChat) {
    createNewChat();
    return appendMessage(entry); // Recurse to append to the newly created chat
  }
  
  entry.timestamp = Date.now();
  currentChat.messages.push(entry);
  currentChat.updatedAt = Date.now();
  
  // Auto-generate title from first user message
  if (currentChat.messages.length === 1 && entry.role === 'user') {
    const text = entry.text || '';
    currentChat.title = text.slice(0, 50) + (text.length > 50 ? '...' : '');
  }
  
  saveAllChats();
  renderChat();
}

// ** START BUTTON FIX: Wrap all event listeners and init code in DOMContentLoaded **
document.addEventListener('DOMContentLoaded', () => {

  // Event handlers
  document.getElementById('newChatBtn').onclick = () => {
    createNewChat();
  };

  document.getElementById('captureBtn').onclick = async ()=>{
    try{
      const r = await fetch('/capture');
      const j = await r.json();
      if(j.img){
        const w = window.open();
        w.document.body.style.margin='0';
        w.document.body.style.background='#000';
        const img = new Image();
        img.src = 'data:image/jpeg;base64,'+j.img;
        img.style.width='100%';
        img.style.height='100vh';
        img.style.objectFit='contain';
        w.document.body.appendChild(img);
      } else {
        alert('No image available');
      }
    }catch(e){ 
      alert('Capture failed: '+e); 
    }
  };

  document.getElementById('accBtn').onclick = async ()=>{
    try{
      const r = await fetch('/capture');
      const j = await r.json();
      if(j.img){
        accumulated.unshift('data:image/jpeg;base64,'+j.img);
        if(accumulated.length>60) accumulated.pop();
        saveAcc();
      }
    }catch(e){ 
      alert('Accumulate failed: '+e); 
    }
  };

  document.getElementById('clearBtn').onclick = ()=>{ 
    if(confirm('Clear all queued screenshots?')){ 
      accumulated=[]; 
      saveAcc(); 
    } 
  };

  document.getElementById('clearChatBtn').onclick = ()=>{ 
    if(confirm('Clear current chat history?')){ 
      const currentChat = getCurrentChat();
      if (currentChat) {
        currentChat.messages = [];
        currentChat.updatedAt = Date.now();
        saveAllChats();
        renderChat();
      }
    } 
  };

  document.getElementById('killBtn').onclick = async ()=>{
    if(!confirm('⚠️ Kill the server? This will stop the application.')) return;
    const secret = prompt('Enter kill secret:', '{{ KILL_SECRET }}');
    try{
      await fetch('/kill', {
        method:'POST', 
        headers:{'Content-Type':'application/json'}, 
        body: JSON.stringify({secret})
      });
      alert('Kill signal sent');
    }catch(e){ 
      alert('Kill failed: '+e); 
    }
  };

  // ** START JS FIX 4: Update streamBtn to save images with message **
  document.getElementById('streamBtn').onclick = async ()=>{
    if(isStreaming) return;
    
    const prompt = promptEl.value.trim();
    if(!prompt){
      alert('Please enter a prompt');
      return;
    }
    
    if (!currentChatId) {
      createNewChat();
    }
    
    const images = accumulated.slice(); // Get images
    accumulated = []; 
    saveAcc();
    
    // Get the formatted history BEFORE appending the new message
    const history = getFormattedHistory();
    
    // Save the new user message WITH its images
    appendMessage({role:'user', text: prompt, images: images}); 
    
    isStreaming = true;
    loadingEl.style.display = 'flex';
    document.getElementById('streamBtn').disabled = true;
    
    await fetch('/ensure_session', {
      method:'POST', 
      headers:{'Content-Type':'application/json'}, 
      body: JSON.stringify({sid})
    });
    
    await fetch('/send', {
      method:'POST', 
      headers:{'Content-Type':'application/json'}, 
      body: JSON.stringify({sid, prompt, images, history}) 
    });
    
    const source = new EventSource('/events?sid='+sid);
    let aiText = '';
    let streamingEntry = null;
    let streamingEl = null; 
    
    // ** REVERTED to simple, fast .innerText streaming **
    source.onmessage = (ev) => {
      if(ev.data === '[DONE]'){
        if(streamingEntry){
          streamingEntry._streaming = false;
          streamingEntry.reply = aiText; // Save final text
        }
        isStreaming = false;
        loadingEl.style.display = 'none';
        document.getElementById('streamBtn').disabled = false;
        source.close();
        saveAllChats(); // Save the final message
        renderChat(); // Final render with full formatting
        return;
      }
      
      let chunk;
      try {
          chunk = JSON.parse(ev.data);
      } catch (e) {
          chunk = ev.data; // Fallback
      }

      aiText += chunk; 
      
      const currentChat = getCurrentChat();
      if (!currentChat) return;
      
      if(!streamingEntry){
        streamingEntry = {role:'ai', reply: aiText, _streaming: true, timestamp: Date.now()};
        currentChat.messages.push(streamingEntry);
        currentChat.updatedAt = Date.now();
        renderChat(); 
        streamingEl = document.getElementById('streaming-content');
      } else {
        streamingEntry.reply = aiText; 
        
        if (streamingEl) {
            // This is the fast, stable way
            streamingEl.innerText = aiText; 
        }
      }
      
      chatEl.scrollTop = chatEl.scrollHeight;
    };
    
    source.onerror = (e) => { 
      console.warn('SSE error', e); 
      isStreaming = false;
      loadingEl.style.display='none'; 
      document.getElementById('streamBtn').disabled = false;
      
      if (streamingEntry) {
        streamingEntry._streaming = false;
        streamingEntry.reply = aiText; 
      }
      
      saveAllChats(); 
      renderChat(); 
      source.close(); 
    };
  };
  // ** END JS FIX 4 **

  // ** START JS FIX 5: Update onceBtn to save images with message **
  document.getElementById('onceBtn').onclick = async ()=>{
    const prompt = promptEl.value.trim();
    if(!prompt){
      alert('Please enter a prompt');
      return;
    }
    
    if (!currentChatId) {
      createNewChat();
    }
    
    const images = accumulated.slice(); // Get images
    accumulated = []; 
    saveAcc();
    
    // Get the formatted history BEFORE appending the new message
    const history = getFormattedHistory();
    
    // Save the new user message WITH its images
    appendMessage({role:'user', text: prompt, images: images});
    
    try{
      const r = await fetch('/send_once', {
        method:'POST', 
        headers:{'Content-Type':'application/json'}, 
        body: JSON.stringify({prompt, images, history})
      });
      const j = await r.json();
      appendMessage({role:'ai', reply: j.reply});
    }catch(e){
      appendMessage({role:'ai', reply: `Error: ${e}`});
    }
  };
  // ** END JS FIX 5 **

  // FPS counter
  let last_ts = 0, frames = 0;
  setInterval(()=>{
    const now = Date.now();
    frames++;
    if(!last_ts) last_ts = now;
    if(now - last_ts >= 1000){
      fpsEl.textContent = frames;
      frames = 0;
      last_ts = now;
    }
  }, 500);

  // Resizable right panel
  const resizeHandle = document.getElementById('resizeHandle');
  const rightPanel = document.querySelector('.right');
  let isResizing = false;

  resizeHandle.addEventListener('mousedown', (e) => {
    isResizing = true;
    resizeHandle.classList.add('dragging');
    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
  });

  document.addEventListener('mousemove', (e) => {
    if(!isResizing) return;
    const newWidth = window.innerWidth - e.clientX;
    if(newWidth >= 320 && newWidth <= 800){
      rightPanel.style.width = newWidth + 'px';
    }
  });

  document.addEventListener('mouseup', () => {
    if(isResizing){
      isResizing = false;
      resizeHandle.classList.remove('dragging');
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    }
  });

  // Resizable sidebar
  const sidebarResizeHandle = document.getElementById('sidebarResizeHandle');
  const sidebar = document.querySelector('.sidebar');
  let isSidebarResizing = false;

  sidebarResizeHandle.addEventListener('mousedown', (e) => {
    isSidebarResizing = true;
    sidebarResizeHandle.classList.add('dragging');
    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
  });

  document.addEventListener('mousemove', (e) => {
    if(!isSidebarResizing) return;
    const newWidth = e.clientX;
    if(newWidth >= 240 && newWidth <= 400){
      sidebar.style.width = newWidth + 'px';
    }
  });

  document.addEventListener('mouseup', () => {
    if(isSidebarResizing){
      isSidebarResizing = false;
      sidebarResizeHandle.classList.remove('dragging');
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    }
  });

  // Keyboard shortcuts
  document.addEventListener('keydown', (e) => {
    // Ctrl/Cmd + Enter to send
    if((e.ctrlKey || e.metaKey) && e.key === 'Enter'){
      e.preventDefault();
      document.getElementById('streamBtn').click();
    }
    // Ctrl/Cmd + K to capture
    if((e.ctrlKey || e.metaKey) && e.key === 'k'){
      e.preventDefault();
      document.getElementById('accBtn').click();
    }
    // Ctrl/Cmd + N for new chat
    if((e.ctrlKey || e.metaKey) && e.key === 'n'){
      e.preventDefault();
      createNewChat();
    }
  });

  // Initialize
  if (allChats.length === 0) {
    createNewChat();
  } else if (!currentChatId || !allChats.find(c => c.id === currentChatId)) {
    currentChatId = allChats[0].id;
    localStorage.setItem('ss_current_chat', currentChatId);
  }

  renderThumbs(); 
  renderChat();
  renderChatHistory();

}); // ** END BUTTON FIX: Close DOMContentLoaded wrapper **
</script>
</body>
</html>
"""
    return render_template_string(template, DEFAULT_PROMPT=DEFAULT_PROMPT, KILL_SECRET=KILL_SECRET)

@app.route("/mjpeg_stream")
def mjpeg_stream():
    def gen():
        boundary = b"--frame"
        while True:
            jpg = LAST_FRAME.get("jpg")
            if not jpg:
                time.sleep(0.01)
                continue
            yield boundary + b"\r\nContent-Type: image/jpeg\r\nContent-Length: " + str(len(jpg)).encode() + b"\r\n\r\n" + jpg + b"\r\n"
            time.sleep(max(0.001, 1.0 / FPS))
    return Response(gen(), mimetype="multipart/x-mixed-replace; boundary=frame")

@app.route("/capture")
def capture():
    jpg = LAST_FRAME.get("jpg")
    if not jpg:
        try:
            with mss.mss() as sct:
                jpg = capture_once(sct)
        except Exception:
            return jsonify({"img": ""})
    return jsonify({"img": base64.b64encode(jpg).decode()})

@app.route("/ensure_session", methods=["POST"])
def ensure_session():
    data = request.get_json(force=True)
    sid = data.get("sid")
    get_session_queue(sid)
    return jsonify({"ok": True})

@app.route("/events")
def events():
    sid = request.args.get("sid")
    if not sid:
        return "missing sid", 400
    q = get_session_queue(sid)

    def stream():
        try:
            while True:
                try:
                    item = q.get(timeout=1) 
                except queue.Empty:
                    yield ": keepalive\n\n"
                    continue
                except GeneratorExit:
                    break
                except Exception as e:
                    yield f": error retrieving queue: {e}\n\n"
                    break

                if item == "[DONE]":
                    yield "data: [DONE]\n\n"
                    break

                text = str(item)
                yield f"data: {json.dumps(text)}\n\n"

        except GeneratorExit:
            pass
        except Exception as e:
            try:
                yield f"data: (server error: {e})\n\n"
            except Exception:
                pass

    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no"
    }
    return Response(stream(), headers=headers)

@app.route("/send", methods=["POST"])
def send():
    data = request.get_json(force=True)
    sid = data.get("sid")
    prompt = data.get("prompt", "")
    images = data.get("images", [])
    history = data.get("history", []) # Get the history (now properly formatted by JS)

    # Python side logic remains the same: it assembles the *new* message
    # and appends it to the *provided history*.
    threading.Thread(target=stream_to_session, args=(sid, prompt, images, history), daemon=True).start()
    return jsonify({"ok": True})

@app.route("/send_once", methods=["POST"])
def send_once():
    data = request.get_json(force=True)
    prompt = data.get("prompt","")
    images = data.get("images", [])
    history = data.get("history", []) # Get the history (now properly formatted by JS)

    if OPENAI_CLIENT and os.getenv("OPENAI_API_KEY"):
        try:
            # 1. Start with the provided chat history
            messages = history or []

            # 2. Prepare the new user message with text and images
            new_message_content = []
            new_message_content.append({"type": "text", "text": prompt})
            for d in (images or []):
                new_message_content.append(
                    {"type": "image_url", "image_url": {"url": d}}
                )
            
            # 3. Append the complete new message
            messages.append({
                "role": "user",
                "content": new_message_content
            })

            # 4. Make the API call
            resp = OPENAI_CLIENT.chat.completions.create(
                model=os.getenv("PREFERRED_MODEL","gpt-4o-mini"), 
                messages=messages, 
                max_tokens=800
            )
            try:
                text = resp.choices[0].message.content
            except Exception:
                text = getattr(resp.choices[0], "text", "") or str(resp) 
            return jsonify({"reply": text})
        except Exception as e:
            return jsonify({"reply": f"(error) {e}"})
    else:
        return jsonify({"reply": "(mock) This is a synchronous mock response.\n\History was received.\n```python\nprint('hello')\n```"})

@app.route("/kill", methods=["POST"])
def kill():
    data = request.get_json(force=True)
    if not data or data.get("secret") != KILL_SECRET:
        return jsonify({"ok": False}), 403
    def stop():
        time.sleep(0.2)
        os._exit(0)
    threading.Thread(target=stop, daemon=True).start()
    return jsonify({"ok": True})

def keyboard_listener():
    if not keyboard:
        return
    try:
        # Hotkey for emergency kill (Ctrl+Shift+K)
        keyboard.add_hotkey('ctrl+shift+k', lambda: os._exit(0))
        keyboard.wait()
    except Exception:
        pass

def daemonize():
    if os.name != 'posix':
        return
    try:
        pid = os.fork()
        if pid > 0:
            sys.exit(0)
    except OSError:
        return
    os.setsid()
    try:
        pid = os.fork()
        if pid > 0:
            sys.exit(0)
    except OSError:
        return
    sys.stdout.flush(); sys.stderr.flush()
    with open('/dev/null','rb',0) as f:
        os.dup2(f.fileno(), sys.stdin.fileno())
    with open('/dev/null','ab',0) as f:
        os.dup2(f.fileno(), sys.stdout.fileno())
        os.dup2(f.fileno(), sys.stderr.fileno())

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=7860)
    parser.add_argument("--daemon", action="store_true")
    args = parser.parse_args()
    if args.daemon:
        daemonize()
    t = threading.Thread(target=capture_loop, daemon=True)
    t.start()
    k = threading.Thread(target=keyboard_listener, daemon=True)
    k.start()
    app.run(host=args.host, port=args.port, threaded=True)

if __name__ == "__main__":
    main()