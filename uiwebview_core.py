# -*- coding: utf-8 -*-
import time, os, json, datetime, queue, threading, re, shutil
import console
import ui
from objc_util import (
    ObjCClass, ObjCInstance, ns, on_main_thread, create_objc_class, sel, nsdata_to_bytes
)
import sys

# =======================
# Constants
# =======================
REPLAY_MODE = False  # 如果False,则不进行replay请求,节省算力
event_log_printout = False  # 在终端打印event,反之则禁掉打印,这样子不会变得很卡
NAV_log_printout = True
DOM_status_printout = True  # 是否是否打印DOM就绪状态日志
ENABLE_LOG = True      # False 就不写入/log   里面,只抓取,不写入log,这样子可以优化一点性能,如果event_log_printout = True 可以打印event,如果是False就不用打印,就当静默抓取了
ENABLE_HOOK = True     # 直接禁掉js 抓包 dom performance api 包括replaymode等一切抓包方式,同时自然也让ENABLE_LOG = False,因为关闭了功能就没必要log写入磁盘了,做为一个普通的webview方式,同时event_log_printout = False ,因为也没意义
HOOK_DYNAMIC_JS_printout = True
HOOK_WS_ES_printout = True
HOOK_MUTATION_printout = True

if not ENABLE_HOOK:
    REPLAY_MODE = False
    ENABLE_LOG = False
    event_log_printout = False  # 强制禁用打印,因为无意义

# =======================
# ObjC 类引用 (UIWebView)
# =======================
UIWebView = ObjCClass('UIWebView')
NSURLRequest = ObjCClass('NSURLRequest')
NSURL = ObjCClass('NSURL')
UIButton = ObjCClass('UIButton')
UIColor = ObjCClass('UIColor')
UIScreen = ObjCClass('UIScreen')
UIApplication = ObjCClass('UIApplication')
NSFileManager = ObjCClass('NSFileManager')
NSHTTPCookieStorage = ObjCClass('NSHTTPCookieStorage')
NSURLSession = ObjCClass('NSURLSession')
NSURLSessionConfiguration = ObjCClass('NSURLSessionConfiguration')
NSOperationQueue = ObjCClass('NSOperationQueue')
NSMutableURLRequest = ObjCClass('NSMutableURLRequest')
NSData = ObjCClass('NSData')
NSObject = ObjCClass('NSObject')

# =======================
# NSURLSession Delegate for replay
# =======================
_TASK_STORE, _KEEP, _CHAIN_STORE = {}, [], {}

# NEW: Max body size for replay (2MB)
MAX_BODY = 1024 * 1024 * 2
# NEW: Max in-memory before streaming to file
MAX_INMEM = 1024 * 512  # 512KB

def URLSession_dataTask_didReceiveData_(_self, _cmd, session, dataTask, data):
    task_key = ObjCInstance(dataTask).ptr
    buf = _TASK_STORE.setdefault(task_key, {"data": bytearray(), "done": False, "headers": {}, "status": 0, "streamed": False, "file": None})
    nsdata = ObjCInstance(data)
    chunk = nsdata_to_bytes(nsdata)
    # MODIFIED: Limit body size; stream large bodies to file
    if len(buf["data"]) + len(chunk) < MAX_BODY:
        if len(buf["data"]) < MAX_INMEM:
            buf["data"].extend(chunk)
        else:
            if not buf["streamed"]:
                # Create temp file for streaming
                tmp_dir = os.path.join(LOG_DIR, 'tmp')
                if ENABLE_LOG:
                    os.makedirs(tmp_dir, exist_ok=True)
                tmp_path = os.path.join(tmp_dir, f"tmp_{task_key}.bin")
                buf["file"] = open(tmp_path, 'wb')
                buf["file"].write(buf["data"])
                buf["data"].clear()
                buf["streamed"] = True
            buf["file"].write(chunk)
    # Else: Discard excess (log it)
    else:
        print(f"[REPLAY] Body exceeded {MAX_BODY} bytes for task {task_key}; discarding excess.")

def URLSession_task_didReceiveResponse_(_self, _cmd, session, task, response):
    task_key = ObjCInstance(task).ptr
    buf = _TASK_STORE.get(task_key)
    if buf is not None:
        buf["response"] = ObjCInstance(response)
        buf["headers"] = dict(ObjCInstance(response).allHeaderFields() or {})
        buf["status"] = ObjCInstance(response).statusCode()
        chain = _CHAIN_STORE.setdefault(task_key, [])
        current = {
            "url": str(ObjCInstance(task).currentRequest().URL()),
            "status": buf["status"],
            "headers": buf["headers"]
        }
        chain.append(current)
        if 300 <= buf["status"] < 400:
            buf["is_redirect"] = True
            reason = "unknown"
            if "Strict-Transport-Security" in current["headers"]:
                reason = "HSTS"
            elif current["url"].startswith("http:") and current["headers"].get("Location", "").startswith("https:"):
                reason = "http_to_https"
            elif buf["status"] == 302 and "/login" in current["headers"].get("Location", ""):
                reason = "login_redirect"
            current["reason"] = reason

def URLSession_task_didCompleteWithError_(_self, _cmd, session, task, error):
    task_key = ObjCInstance(task).ptr
    buf = _TASK_STORE.get(task_key)
    if buf is not None:
        buf["done"] = True
        buf["chain"] = _CHAIN_STORE.pop(task_key, [])
        if error:
            buf["error"] = str(ObjCInstance(error).localizedDescription())
        # MODIFIED: Close file if streamed
        if buf.get("streamed") and buf["file"]:
            buf["file"].close()

SessionDelegate = create_objc_class(
    'PySessionDelegate',
    methods=[URLSession_dataTask_didReceiveData_, URLSession_task_didReceiveResponse_, URLSession_task_didCompleteWithError_],
    protocols=['NSURLSessionDataDelegate','NSURLSessionTaskDelegate'],
    superclass=NSObject
)

def make_session():
    config = NSURLSessionConfiguration.ephemeralSessionConfiguration()  # Ephemeral to avoid pollution
    config.setHTTPAdditionalHeaders_({
        "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5_1 like Mac OS X) "
                      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 "
                      "Mobile/15E148 Safari/604.1"
    })
    config.setHTTPShouldSetCookies_(False)
    delegate = SessionDelegate.new()
    queue = NSOperationQueue.alloc().init()  # Background queue
    session = NSURLSession.sessionWithConfiguration_delegate_delegateQueue_(config, delegate, queue)
    _KEEP.extend([config, delegate, queue, session])
    return session

def ios_request(session, method, url, body=None, headers=None):
    req = NSMutableURLRequest.requestWithURL_(NSURL.URLWithString_(ns(url)))
    req.setHTTPMethod_(method)
    if headers:
        for k, v in headers.items():
            req.setValue_forHTTPHeaderField_(ns(v), ns(k))
    if body:
        if isinstance(body, str):
            body = body.encode("utf-8")
        req.setHTTPBody_(NSData.dataWithBytes_length_(body, len(body)))
    task = session.dataTaskWithRequest_(req)
    key = task.ptr
    _TASK_STORE[key] = {"data": bytearray(), "done": False, "headers": {}, "response": None, "status": 0, "streamed": False, "file": None}
    task.resume()
    while not _TASK_STORE[key]["done"]:
        time.sleep(0.01)
    buf = _TASK_STORE[key]
    # MODIFIED: Use file if streamed, else memory
    if buf.get("streamed") and buf["file"]:
        buf["file"].seek(0)
        data = buf["file"].read()
        buf["file"].close()
        if ENABLE_LOG:
            os.remove(buf["file"].name)  # Clean up temp
    else:
        data = bytes(buf["data"])
    resp = buf["response"]
    resp_headers = buf["headers"]
    err = buf.get("error")
    status = buf["status"]
    chain = buf.get("chain", [])
    del _TASK_STORE[key]
    return status, resp_headers, data, err, chain

# Log directory setup with timestamp
TIMESTAMP = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
LOG_DIR = os.path.join('log', TIMESTAMP)
ALL_REQUEST_LOG_DIR = os.path.join(LOG_DIR, 'ALL_request_log')
NAV_DIR = os.path.join(LOG_DIR, 'navigation')
DOM_JS_DIR = os.path.join(LOG_DIR, 'dom_js')
EVENT_DIR = os.path.join(LOG_DIR, 'event')
HTTPS_SOURCE_DIR = os.path.join(LOG_DIR, 'https_source')
JS_HOOK_SOURCE_DIR = os.path.join(LOG_DIR, 'js_hook_source')
NSURLSESSION_JS_SOURCE_DIR = os.path.join(LOG_DIR, 'nsurlsession_js_source')
PERFORMANCE_API_DIR = os.path.join(LOG_DIR, 'performance_api')
CACHE_LOG_DIR = os.path.join(LOG_DIR, 'Cache_log')
REDIRECT_LOG_DIR = os.path.join(LOG_DIR, 'Redirect_log')
HOOK_DYNAMIC_JS_DIR = os.path.join(LOG_DIR, 'HOOK_DYNAMIC_JS')
HOOK_WS_ES_DIR = os.path.join(LOG_DIR, 'HOOK_WS_ES')
HOOK_MUTATION_DIR = os.path.join(LOG_DIR, 'HOOK_MUTATION')
if ENABLE_LOG:
    os.makedirs(NAV_DIR, exist_ok=True)
    os.makedirs(DOM_JS_DIR, exist_ok=True)
    os.makedirs(EVENT_DIR, exist_ok=True)
    os.makedirs(HTTPS_SOURCE_DIR, exist_ok=True)
    os.makedirs(JS_HOOK_SOURCE_DIR, exist_ok=True)
    os.makedirs(NSURLSESSION_JS_SOURCE_DIR, exist_ok=True)
    os.makedirs(PERFORMANCE_API_DIR, exist_ok=True)
    os.makedirs(ALL_REQUEST_LOG_DIR, exist_ok=True)
    os.makedirs(CACHE_LOG_DIR, exist_ok=True)
    os.makedirs(REDIRECT_LOG_DIR, exist_ok=True)
    os.makedirs(HOOK_DYNAMIC_JS_DIR, exist_ok=True)
    os.makedirs(HOOK_WS_ES_DIR, exist_ok=True)
    os.makedirs(HOOK_MUTATION_DIR, exist_ok=True)
EVENT_LOG_FILE = os.path.join(EVENT_DIR, 'eventlog.txt')
META_FILE = os.path.join(LOG_DIR, 'meta.txt')

# =======================
# Descriptor Queue (thread-safe)
# =======================
descriptor_queue = queue.Queue()

# =======================
# Executor Thread
# =======================
def executor_thread(wk, session):
    while True:
        descriptor = descriptor_queue.get()
        if descriptor is None:  # Shutdown signal
            break
        try:
            wk.replay_request(descriptor)
        except Exception as e:
            wk.log_event(f"[REPLAY] Error: {e}")

# =======================
# 持久化会话实现(保存 storage, cookies 手动处理)
# =======================
class PersistentMiniWK:
    def __init__(self, frame, session_id="persist_default", persistent=True):
        self.frame = frame
        self.session_id = session_id
        self.persistent = persistent
        self.webview = None
        self.small_mode = False
        self.mini_mode = False
        self.storage_file = f"storage_{session_id}.json" if persistent else None

        self.navigation_history = []
        self.current_url_index = -1
        self.current_url_cache = None

        self.is_closing = False
        self.safe_to_access = True

        self.button_handler = None
        self.button_handlers_retain = []

        self.mutation_count = 0
        self.load_time = None
        self.dom_snapshot_count = 0
        self.js_fetch_count = 0
        self.js_xhr_count = 0
        self.nav_request_count = 0
        self.nav_response_count = 0

        self.last_poll_state = {}
        self.last_performance_entries = []
        self.poll_interval = 1.0  # 轮询间隔
        self._last_snapshot = 0  # 节流 snapshot

        self.last_ready_state = None
        self.last_ready_print_time = 0

        self.session = make_session()  # NSURLSession for replay
        self.executor_thread = threading.Thread(target=executor_thread, args=(self, self.session))
        if REPLAY_MODE and ENABLE_HOOK:
            self.executor_thread.start()

        self.create_button_handler()

    def shutdown(self):
        if REPLAY_MODE and ENABLE_HOOK:
            descriptor_queue.put(None)  # Shutdown executor
            self.executor_thread.join()

    def get_file_path(self, filename):
        fm = NSFileManager.defaultManager()
        docs_dir = fm.URLsForDirectory_inDomains_(9, 1).firstObject()
        file_url = docs_dir.URLByAppendingPathComponent_(ns(filename))
        return str(file_url.path())

    def log_event(self, event_str):
        if event_log_printout:
            print(event_str)
        if ENABLE_LOG:
            ts = datetime.datetime.now().isoformat()
            with open(EVENT_LOG_FILE, 'a', encoding='utf-8') as f:
                f.write(f"[{ts}] {event_str}\n")

    def _on_navigate(self, url):
        self.current_url_cache = url
        if NAV_log_printout:
            print(f"[NAV] {url}")

    def start_polling(self):
        if not ENABLE_HOOK:
            return
        def _poll():
            if not self.safe_to_access or not self.webview:
                return
            try:
                self.poll_js_state()
            except Exception as e:
                self.log_event(f"[POLL] Error: {e}")
            finally:
                ui.delay(_poll, self.poll_interval)
        ui.delay(_poll, self.poll_interval)

    @on_main_thread
    def poll_js_state(self):
        # Check DOM ready state and log if enabled, but only on change
        if DOM_status_printout:
            ready_state = self.is_page_ready()
            now = time.time()
            state_str = "complete" if ready_state else "not ready"
            current_url = self.get_current_url() or "unknown"

            should_print = False

            if self.last_ready_state != ready_state:
                should_print = True

            if should_print:
                print(f"[DOM] Ready state: {state_str}  @ {current_url}")
                self.last_ready_print_time = now
                self.last_ready_state = ready_state

        # MODIFIED: Use drain() for consume-and-clear (constant memory)
        js_drain = """
        (function() {
            if (!window.__PY_MONITOR__ || !window.__PY_MONITOR__.drain) return '{}';
            return window.__PY_MONITOR__.drain();
        })()
        """
        raw = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js_drain))
        if raw:
            data = json.loads(str(raw))
            # Process drained data (no last_poll_state needed)
            self.mutation_count += data.get('mutations', 0)
            if data.get('mutations', 0) > 0:
                self.log_event(f"[DOM] mutation +{data['mutations']}")
            for fetch_str in data.get('fetches', []):
                self.save_js_hook_resource(fetch_str, 'fetch')
                if REPLAY_MODE:
                    descriptor = {'type': 'fetch', 'req_str': fetch_str}
                    descriptor_queue.put(descriptor)
            for xhr_str in data.get('xhrs', []):
                self.save_js_hook_resource(xhr_str, 'xhr')
                if REPLAY_MODE:
                    descriptor = {'type': 'xhr', 'req_str': xhr_str}
                    descriptor_queue.put(descriptor)
            for iframe_src in data.get('iframes', []):
                self.log_event(f"[NAV] iframe -> {iframe_src}")
                if REPLAY_MODE:
                    descriptor = {'type': 'iframe', 'req_str': json.dumps({'method': 'GET', 'url': iframe_src})}
                    descriptor_queue.put(descriptor)
            for dj in data.get('dynamic_js', []):
                self.save_dynamic_js(dj)
            for ws in data.get('ws_es', []):
                self.save_ws_es(ws)
            for md in data.get('mutations_details', []):
                self.save_mutation_details(md)

        # Poll performance entries
        js_perf = """
        (function() {
            const entries = performance.getEntriesByType('resource').map(e => ({
              name: e.name,
              initiatorType: e.initiatorType,
              transferSize: e.transferSize,
              startTime: e.startTime,
              responseStart: e.responseStart,
              responseEnd: e.responseEnd,
              responseStatus: e.responseStatus || 0
            }));
            performance.clearResourceTimings();  // Clear immediately after get
            return JSON.stringify(entries);
        })()
        """
        result_perf = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js_perf))
        if result_perf:
            entries = json.loads(str(result_perf))
            for entry in entries:  # No diff; process all since cleared
                self.save_performance_entry(entry)
                self.save_cache_semantic(entry)
            self.last_performance_entries = []  # Reset since cleared

    def save_dynamic_js(self, code_str):
        ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
        filename = f"{ts}_dynamic.js"
        path = os.path.join(HOOK_DYNAMIC_JS_DIR, filename)
        if ENABLE_LOG:
            with open(path, 'w', encoding='utf-8') as f:
                f.write(code_str)
        if HOOK_DYNAMIC_JS_printout:
            print(f"[HOOK_DYNAMIC_JS] Saved dynamic JS to {filename}")

    def save_ws_es(self, ws_data):
        ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
        filename = f"{ts}_ws_es.json"
        path = os.path.join(HOOK_WS_ES_DIR, filename)
        if ENABLE_LOG:
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(ws_data, f, indent=2)
        if HOOK_WS_ES_printout:
            print(f"[HOOK_WS_ES] Saved {ws_data.get('type')} to {filename}")

    def save_mutation_details(self, md_data):
        ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
        filename = f"{ts}_mutation.json"
        path = os.path.join(HOOK_MUTATION_DIR, filename)
        if ENABLE_LOG:
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(md_data, f, indent=2)
        if HOOK_MUTATION_printout:
            print(f"[HOOK_MUTATION] Saved mutation details to {filename}")

    @on_main_thread
    def is_page_ready(self):
        js = "document.readyState"
        result = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js))
        return str(result) == "complete"

    def save_js_hook_resource(self, req_str, trigger_type):
        try:
            req = json.loads(req_str)
            method = req.get('method', 'GET')
            url = req['url']
            body = req.get('body')
            headers = req.get('headers', {})
            ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
            orig_filename = req['url'].split('/')[-1][:50] or 'unknown'
            filename = f"{ts}_{orig_filename}.txt"
            path = os.path.join(JS_HOOK_SOURCE_DIR, filename)
            if REPLAY_MODE:
                status, resp_headers, data, err = ios_request(self.session, method, url, body, headers)[:4]  # Ignore chain here
                content_type = resp_headers.get('Content-Type', '')
                snippet = ''
                if not err and 'javascript' in content_type.lower():
                    decoded_data = data.decode('utf-8', errors='ignore')
                    lines = decoded_data.splitlines()
                    snippet = '\n'.join(lines[:100])
            else:
                status, resp_headers, data, err = 0, {}, b'', 'Replay disabled'
                content_type = ''
                snippet = ''
            if ENABLE_LOG:
                with open(path, 'w', encoding='utf-8') as f:
                    f.write(f"{req['url']}\n")
                    f.write("Request Headers:\n" + json.dumps(req.get('headers', {}), indent=2) + "\n\n")
                    f.write("Request Body:\n" + (req.get('body', '') or '') + "\n\n")
                    f.write("Trigger Type: " + trigger_type + "\n")
                    if snippet:
                        f.write("Code Snippet:\n" + snippet + "\n\n")
                    stack = req.get('stack', '')
                    if stack:
                        f.write("Call Stack:\n" + stack + "\n\n")
                        # Parse stack for primary caller (skip hook frames)
                        lines = stack.split('\n')[2:]  # Skip 'Error' and hook line
                        if lines:
                            caller = lines[0].strip()
                            match = re.search(r'@\s*(https?://.*):(\d+):(\d+)', caller) or re.search(r'at\s+(?:.*\s+)?\((https?://.*):(\d+):(\d+)\)', caller) or re.search(r'at\s+(https?://.*):(\d+):(\d+)', caller)
                            if match:
                                caller_url = match.group(1)
                                line_num = int(match.group(2))
                                f.write(f"Primary Caller: {caller_url}:{line_num}\n")
                                # Try to find saved source and extract snippet
                                snippet = self.extract_code_snippet(caller_url, line_num)
                                if snippet:
                                    f.write("Code Snippet:\n" + snippet + "\n")
                    if REPLAY_MODE:
                        f.write("Response Status: " + str(status) + "\n")
                        f.write("Response Headers:\n" + json.dumps(resp_headers, indent=2) + "\n\n")
                shutil.copy(path, os.path.join(ALL_REQUEST_LOG_DIR, filename))
            self.log_event(f"[JS_HOOK] Saved {trigger_type} {req['url']} to {filename}")
        except Exception as e:
            self.log_event(f"[JS_HOOK] Error saving {trigger_type}: {e}")

    def extract_code_snippet(self, url, line_num, window=50):
        """Search saved dirs for matching file, extract lines around line_num."""
        candidate_names = [url.split('/')[-1][:50], url.split('//')[-1].split('/')[0][:50] if '//' in url else '']
        candidate_names = [c for c in candidate_names if c]
        if not candidate_names:
            return None
        for dir_path in [HTTPS_SOURCE_DIR, NSURLSESSION_JS_SOURCE_DIR, PERFORMANCE_API_DIR, DOM_JS_DIR]:
            for file in os.listdir(dir_path):
                if any(c in file for c in candidate_names) or url in file:
                    path = os.path.join(dir_path, file)
                    try:
                        with open(path, 'r', encoding='utf-8', errors='ignore') as f:
                            lines = f.readlines()
                        start = max(0, line_num - window - 1)
                        end = min(len(lines), line_num + window)
                        return ''.join(lines[start:end])
                    except:
                        pass
        return None

    def save_performance_entry(self, entry):
        ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
        orig_filename = entry['name'].split('/')[-1][:50] or 'unknown'
        filename = f"{ts}_{orig_filename}.json"
        path = os.path.join(PERFORMANCE_API_DIR, filename)
        if ENABLE_LOG:
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(entry, f, indent=2)
            shutil.copy(path, os.path.join(ALL_REQUEST_LOG_DIR, filename))
        initiator = entry['initiatorType']
        trigger_info = f"DOM parse trigger via <{initiator}> tag" if initiator in ['img', 'script', 'link', 'css'] else f"Trigger: {initiator}"
        self.log_event(f"[PERF] Saved resource {entry['name']} to {filename} | {trigger_info}")

    def save_cache_semantic(self, entry):
        ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
        cache_type = "network"
        if entry['transferSize'] == 0:
            cache_type = "memory_cache" if entry['startTime'] < 1 else "disk_cache"  # 粗糙判断,memory更快
        elif entry.get('responseStatus', 0) == 304:
            cache_type = "304_not_modified"
        if cache_type != "network":
            orig_filename = entry['name'].split('/')[-1][:50] or 'unknown'
            filename = f"{ts}_{orig_filename}_cache.json"
            path = os.path.join(CACHE_LOG_DIR, filename)
            entry_copy = entry.copy()
            entry_copy['cache_type'] = cache_type
            if ENABLE_LOG:
                with open(path, 'w', encoding='utf-8') as f:
                    json.dump(entry_copy, f, indent=2)
            self.log_event(f"[CACHE] {cache_type} hit for {entry['name']} to {filename}")

    @on_main_thread
    def capture_dom_snapshot(self):
        if not ENABLE_HOOK:
            return
        now = time.time()
        if self._last_snapshot + 2.0 > now:
            return  # 节流
        self._last_snapshot = now
        js = "document.documentElement.outerHTML"
        result = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js))
        if result:
            self.dom_snapshot_count += 1
            filename = f"dom_snapshot_{self.dom_snapshot_count:03d}.html"
            path = os.path.join(DOM_JS_DIR, filename)
            if ENABLE_LOG:
                with open(path, 'w', encoding='utf-8') as f:
                    f.write(str(result))
            self.log_event(f"[DOM] snapshot saved: {filename}")
            # Parse DOM for resources and log (no enqueue)
            self.log_resources_from_dom(str(result))

    def log_resources_from_dom(self, html):
        # Simple parsing for src/href (use better parser if needed)
        resources = []
        for tag, attr, rel in [('img', 'src', None), ('script', 'src', None), ('link', 'href', 'rel="stylesheet"')]:
            pattern = f'<{tag}.*?{rel + ".*?" if rel else ""}{attr}="(.*?)"'
            for match in re.findall(pattern, html, re.IGNORECASE | re.DOTALL):
                res_url = match
                if res_url.startswith('//'):
                    res_url = 'https:' + res_url
                elif res_url.startswith('/'):
                    base_url = self.get_current_url().rsplit('/', 1)[0]
                    res_url = base_url + res_url
                if res_url.startswith('http'):
                    self.log_event(f"[DOM] Discovered resource (trigger: <{tag}>): {res_url}")
                    # Optional: Enqueue for replay if not JS-initiated
                    if REPLAY_MODE:
                        descriptor = {'type': 'dom_resource', 'req_str': json.dumps({'method': 'GET', 'url': res_url})}
                        descriptor_queue.put(descriptor)

    def replay_request(self, descriptor):
        if not REPLAY_MODE:
            return
        req = json.loads(descriptor['req_str'])
        method = req.get('method', 'GET')
        url = req['url']
        body = req.get('body')
        headers = req.get('headers', {})
        cookie_header = descriptor.get('cookie')
        if cookie_header:
            headers['Cookie'] = cookie_header
        try:
            status, resp_headers, data, err, chain = ios_request(self.session, method, url, body, headers)
            if err:
                self.log_event(f"[REPLAY] Error for {descriptor['type']} {url}: {err}")
                return
            if len(chain) > 1:
                ts_chain = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
                orig_filename_chain = url.split('/')[-1][:50] or 'unknown'
                filename_chain = f"{ts_chain}_redirect_chain_{orig_filename_chain}.json"
                path_chain = os.path.join(REDIRECT_LOG_DIR, filename_chain)
                if ENABLE_LOG:
                    with open(path_chain, 'w', encoding='utf-8') as f:
                        json.dump(chain, f, indent=2)
                self.log_event(f"[REDIRECT] Saved chain for {url} to {filename_chain}")
            content_type = resp_headers.get('Content-Type', '')
            is_binary = any(x in content_type for x in ['image/', 'application/octet-stream', 'video/', 'audio/'])
            ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S%f')
            orig_filename = url.split('/')[-1][:50]
            if not orig_filename:
                orig_filename = url.split('//')[-1].split('/')[0][:50] or 'unknown'
            ext_map = {
                'image/png': 'png',
                'image/jpeg': 'jpg',
                'image/webp': 'webp',
                'image/gif': 'gif',
                'image/svg+xml': 'svg',
                'application/pdf': 'pdf',
                'application/octet-stream': 'bin',
                # Add more as needed, e.g., 'audio/mpeg': 'mp3', 'video/mp4': 'mp4'
            }
            ext = ext_map.get(content_type.lower().split(';')[0], 'txt')
            filename = f"{ts}_{orig_filename}.{ext}"
            if descriptor['type'] in ['fetch', 'xhr', 'iframe']:
                path = os.path.join(NSURLSESSION_JS_SOURCE_DIR, filename)
            else:
                path = os.path.join(HTTPS_SOURCE_DIR, filename)
            if ENABLE_LOG:
                if is_binary:
                    with open(path, 'wb') as f:
                        f.write(data)
                else:
                    decoded_data = data.decode('utf-8', errors='ignore')
                    if 'javascript' in content_type:
                        # 只写入前100行源代码
                        lines = decoded_data.splitlines()
                        limited_body = '\n'.join(lines[:100])
                        with open(path, 'w', encoding='utf-8', errors='ignore') as f:
                            f.write(f"{url}\n")
                            f.write("Request Headers:\n" + json.dumps(headers, indent=2) + "\n\n")
                            f.write("Request Body:\n" + (body if body else '') + "\n\n")
                            f.write("Response Status: " + str(status) + "\n")
                            f.write("Response Headers:\n" + json.dumps(resp_headers, indent=2) + "\n\n")
                            f.write("Response Body (limited to 100 lines):\n" + limited_body)
                    else:
                        with open(path, 'w', encoding='utf-8', errors='ignore') as f:
                            f.write(f"{url}\n")
                            f.write("Request Headers:\n" + json.dumps(headers, indent=2) + "\n\n")
                            f.write("Request Body:\n" + (body if body else '') + "\n\n")
                            f.write("Response Status: " + str(status) + "\n")
                            f.write("Response Headers:\n" + json.dumps(resp_headers, indent=2) + "\n\n")
                            f.write("Response Body:\n" + decoded_data)
                shutil.copy(path, os.path.join(ALL_REQUEST_LOG_DIR, filename))
            self.log_event(f"[REPLAY] Saved {descriptor['type']} {url} to {filename}")
        except Exception as e:
            self.log_event(f"[REPLAY] Failed for {url}: {e}")

    def create_button_handler(self):
        sid = self.session_id.replace('-', '_')
        def toggleSize_(handler_self, cmd, sender):
            self.toggleSize()
        def goBack_(handler_self, cmd, sender):
            self.goBack()
        def goForward_(handler_self, cmd, sender):
            self.goForward()
        def refreshPage_(handler_self, cmd, sender):
            self.refreshPage()
        def resizeMini_(handler_self, cmd, sender):
            self.toggle_mini()
        toggleSize_.encoding = b'v@:@'
        goBack_.encoding = b'v@:@'
        goForward_.encoding = b'v@:@'
        refreshPage_.encoding = b'v@:@'
        resizeMini_.encoding = b'v@:@'
        handler_class = create_objc_class(
            'PersistButtonHandler_' + sid,
            methods=[toggleSize_, goBack_, goForward_, refreshPage_, resizeMini_]
        )
        self.button_handler = handler_class.new()
        self.button_handlers_retain.append(self.button_handler)

    def create_navigation_delegate(self):
        sid = self.session_id.replace('-', '_')
        def webViewDidFinishLoad_(del_self, cmd, webView):
            try:
                current_url = self.get_current_url()
                if current_url:
                    self.log_event(f"[OK ] page snapshot ready")
                    if not self.navigation_history or self.navigation_history[-1] != current_url:
                        self.navigation_history.append(current_url)
                        self.current_url_index = len(self.navigation_history) - 1
                    if REPLAY_MODE and ENABLE_HOOK:
                        descriptor = {'type': 'main', 'req_str': json.dumps({'method': 'GET', 'url': current_url})}
                        descriptor_queue.put(descriptor)
                if self.persistent:
                    self.load_storage()
                self.load_time = time.time()
                # MODIFIED: Inject hooks only if not blacklisted
                if ENABLE_HOOK and "so.com" not in current_url:
                    self.inject_hooks()
                # MODIFIED: Snapshot once per load (no mutation trigger for so.com-like)
                self.capture_dom_snapshot()  # initial snapshot
            except Exception as e:
                print(f"❌ [{self.session_id}] finish load error: {e}")

        def webView_shouldStartLoadWithRequest_navigationType_(del_self, cmd, webView, request, nav_type):
            try:
                url = str(ObjCInstance(request).URL().absoluteString())
                self._on_navigate(url)
                return True
            except Exception as e:
                print(f"❌ [{self.session_id}] shouldStartLoad error: {e}")
                return True

        webViewDidFinishLoad_.encoding = b'v@:@'
        webView_shouldStartLoadWithRequest_navigationType_.encoding = b'B@:@@@'  # 返回 BOOL

        delegate_class = create_objc_class(
            'PersistMiniWKDelegate_' + sid,
            methods=[webViewDidFinishLoad_, webView_shouldStartLoadWithRequest_navigationType_],
            protocols=['UIWebViewDelegate']
        )
        return delegate_class.new()

    @on_main_thread
    def inject_hooks(self):
        if not ENABLE_HOOK:
            return
        # MODIFIED: Add pushLimit and drain to JS monitor
        js_hooks = """
        function pushLimit(arr, v, limit=100) {
          arr.push(v);
          if (arr.length > limit) arr.shift();
        }
        window.__PY_MONITOR__ = {mutations:0, fetches:[], xhrs:[], iframes:[], dynamic_js:[], ws_es:[], mutations_details:[]};

        const observer = new MutationObserver(m => {
          window.__PY_MONITOR__.mutations += m.length;
          pushLimit(window.__PY_MONITOR__.mutations_details, JSON.stringify(m.map(r => ({type: r.type, target: r.target.tagName || 'TEXT', attributeName: r.attributeName, addedNodes: Array.from(r.addedNodes || []).map(n => n.tagName || 'TEXT').join(','), removedNodes: Array.from(r.removedNodes || []).map(n => n.tagName || 'TEXT').join(',') }))), 50);
        });
        observer.observe(document, {subtree:true, childList:true, attributes: true});

        const rawFetch = window.fetch;
        window.fetch = function(input, init = {}){
          let headers = {};
          if (init.headers) {
            if (init.headers instanceof Headers) {
              init.headers.forEach((value, key) => {
                headers[key] = value;
              });
            } else {
              headers = init.headers;
            }
          }
          let req = {url: typeof input === 'string' ? input : input.url, method: init.method || 'GET', headers: headers, body: init.body ? init.body.toString() : null, stack: new Error().stack};
          pushLimit(window.__PY_MONITOR__.fetches, JSON.stringify(req), 100);
          return rawFetch(input, init);
        };

        const rawXHR = window.XMLHttpRequest;
        window.XMLHttpRequest = function(){
          let xhr = new rawXHR();
          xhr._py_req = {headers: {}, stack: ''};
          let rawOpen = xhr.open;
          xhr.open = function(method, url){
            xhr._py_req.method = method;
            xhr._py_req.url = url;
            return rawOpen.apply(this, arguments);
          };
          let rawSetHeader = xhr.setRequestHeader;
          xhr.setRequestHeader = function(header, value){
            xhr._py_req.headers[header] = value;
            return rawSetHeader.apply(this, arguments);
          };
          let rawSend = xhr.send;
          xhr.send = function(body){
            xhr._py_req.body = body ? body.toString() : null;
            xhr._py_req.stack = new Error().stack;
            pushLimit(window.__PY_MONITOR__.xhrs, JSON.stringify(xhr._py_req), 100);
            return rawSend.apply(this, arguments);
          };
          return xhr;
        };

        document.querySelectorAll('iframe').forEach(iframe => {
          pushLimit(window.__PY_MONITOR__.iframes, iframe.src || 'unknown', 100);
        });

        const rawOpen = window.open;
        window.open = function(url) {
          if (typeof url === "string" && !url.startsWith("http")) {
            return null;
          }
          return rawOpen.apply(this, arguments);
        };

        const rawEval = window.eval;
        window.eval = function(code) {
          pushLimit(window.__PY_MONITOR__.dynamic_js, code, 50);
          return rawEval(code);
        };

        const rawFunction = window.Function;
        window.Function = function(...args) {
          const code = args[args.length - 1];
          pushLimit(window.__PY_MONITOR__.dynamic_js, code, 50);
          return rawFunction(...args);
        };

        const rawWebSocket = window.WebSocket;
        window.WebSocket = function(url, protocols) {
          pushLimit(window.__PY_MONITOR__.ws_es, JSON.stringify({type: 'WebSocket', url: url, protocols: protocols}), 50);
          const ws = new rawWebSocket(url, protocols);
          ws.addEventListener('message', (e) => {
            pushLimit(window.__PY_MONITOR__.ws_es, JSON.stringify({type: 'WebSocket_message', data: e.data.toString()}), 50);
          });
          return ws;
        };

        const rawEventSource = window.EventSource;
        window.EventSource = function(url, options) {
          pushLimit(window.__PY_MONITOR__.ws_es, JSON.stringify({type: 'EventSource', url: url, options: options}), 50);
          const es = new rawEventSource(url, options);
          es.addEventListener('message', (e) => {
            pushLimit(window.__PY_MONITOR__.ws_es, JSON.stringify({type: 'EventSource_message', data: e.data}), 50);
          });
          return es;
        };

        window.__PY_MONITOR__.drain = function(){
          const out = {
            fetches: window.__PY_MONITOR__.fetches.splice(0),
            xhrs: window.__PY_MONITOR__.xhrs.splice(0),
            iframes: window.__PY_MONITOR__.iframes.splice(0),
            mutations: window.__PY_MONITOR__.mutations,
            dynamic_js: window.__PY_MONITOR__.dynamic_js.splice(0),
            ws_es: window.__PY_MONITOR__.ws_es.splice(0),
            mutations_details: window.__PY_MONITOR__.mutations_details.splice(0)
          };
          window.__PY_MONITOR__.mutations = 0;
          return JSON.stringify(out);
        };
        """
        result = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js_hooks))
        if result:
            print(f"JS hooks injected: {str(result)}")

    # storage 保存与加载 (同步)
    @on_main_thread
    def save_storage(self):
        if not self.webview or not self.persistent:
            return
        js = """
        (function(){
            try {
                var result = {local: {}, session: {}, url: window.location.href || ''};
                var keys = Object.keys(localStorage);
                for(var i = 0; i < keys.length; i++) {
                    result.local[keys[i]] = localStorage.getItem(keys[i]);
                }
                keys = Object.keys(sessionStorage);
                for(var i = 0; i < keys.length; i++) {
                    result.session[keys[i]] = sessionStorage.getItem(keys[i]);
                }
                return JSON.stringify(result);
            } catch(e) {
                return '{}';
            }
        })();
        """
        result = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js))
        if result:
            data_str = str(result)
            if data_str:
                data = json.loads(data_str)
                file_path = self.get_file_path(self.storage_file)
                with open(file_path, "w", encoding="utf8") as f:
                    json.dump(data, f, ensure_ascii=False, indent=2)
                print(f" [{self.session_id}] Storage saved")

    @on_main_thread
    def load_storage(self):
        if not self.webview or not self.persistent:
            return
        file_path = self.get_file_path(self.storage_file)
        if not os.path.exists(file_path):
            return
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                storage_data = json.load(f)
        except Exception as e:
            print(f"❌ [{self.session_id}] Load storage failed: {e}")
            return
        js = """
        (function() {
            try {
                var data = %s;
                for (var key in data.local) {
                    localStorage.setItem(key, data.local[key]);
                }
                for (var key in data.session) {
                    sessionStorage.setItem(key, data.session[key]);
                }
                return 'Storage loaded successfully';
            } catch(e) {
                return 'Error: ' + e.message;
            }
        })();
        """ % json.dumps(storage_data, ensure_ascii=False)
        result = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js))
        if result:
            print(f"[{self.session_id}] Storage inject result: {str(result)}")

    # =======================
    # 创建 WebView (UIWebView, 同步 JS)
    # =======================
    @on_main_thread
    def load(self, url):
        self.webview = UIWebView.alloc().initWithFrame_(self.frame)

        self.nav_delegate = self.create_navigation_delegate()
        self.webview.setDelegate_(self.nav_delegate)

        print(f"📁 [{self.session_id}] Session 创建 (持久)")

        if self.persistent:
            self.load_storage()

        self.load_url(url)

        root = UIApplication.sharedApplication().keyWindow().rootViewController().view()
        root.addSubview_(self.webview)
        self.add_buttons(root)

    @on_main_thread
    def load_url(self, url):
        if not url.startswith("http"):
            url = "https://" + url
        print(f" [{self.session_id}] Loading: {url}")
        ns_url = NSURL.URLWithString_(ns(url))
        req = NSURLRequest.requestWithURL_(ns_url)
        self.webview.loadRequest_(req)
        if not self.navigation_history or self.navigation_history[-1] != url:
            self.navigation_history.append(url)
            self.current_url_index = len(self.navigation_history) - 1

    @on_main_thread
    def add_buttons(self, root):
        def make_btn(title, x, action, color="gray"):
            btn = UIButton.buttonWithType_(0)
            btn.setFrame_(((x, 30), (32, 32)))
            btn.setTitle_forState_(ns(title), 0)
            if color == "red":
                btn.setBackgroundColor_(UIColor.redColor())
            elif color == "blue":
                btn.setBackgroundColor_(UIColor.blueColor())
            elif color == "green":
                btn.setBackgroundColor_(UIColor.greenColor())
            elif color == "gray":
                btn.setBackgroundColor_(UIColor.grayColor())
            else:
                btn.setBackgroundColor_(UIColor.blackColor())
            btn.setTitleColor_forState_(UIColor.whiteColor(), 0)
            btn.layer().setCornerRadius_(16)
            btn.layer().setMasksToBounds_(True)
            btn.addTarget_action_forControlEvents_(self.button_handler, sel(action), 1 << 6)
            root.addSubview_(btn)
            self.button_handlers_retain.append(btn)
        make_btn("⇱", 10, "toggleSize:", "blue")
        make_btn("-", 50, "resizeMini:", "gray")  # 修改为默认颜色
        make_btn("←", 90, "goBack:", "gray")
        make_btn("→", 130, "goForward:", "gray")
        make_btn("↻", 170, "refreshPage:", "green")

    @on_main_thread
    def toggle_mini(self, _cmd=None):
        if not self.safe_to_access:
            return
        if self.mini_mode:
            self.resize_full()
        else:
            self.resize_offscreen()
        self.mini_mode = not self.mini_mode

    @on_main_thread
    def resize_offscreen(self):
        if self.webview:
            screen = UIScreen.mainScreen().bounds()
            w, h = 1, 1  # 最小大小
            x, y = screen.size.width, screen.size.height  # 移出屏幕
            self.webview.setFrame_(((x, y), (w, h)))

    @on_main_thread
    def goBack(self, _cmd=None):
        if not self.safe_to_access:
            return
        if self.webview:
            self.webview.goBack()

    @on_main_thread
    def goForward(self, _cmd=None):
        if not self.safe_to_access:
            return
        if self.webview:
            self.webview.goForward()

    @on_main_thread
    def refreshPage(self, _cmd=None):
        if not self.safe_to_access:
            return
        if self.webview:
            self.webview.reload()

    @on_main_thread
    def toggleSize(self, _cmd=None):
        if not self.safe_to_access:
            return
        if self.small_mode:
            self.resize_full()
        else:
            self.resize_small()
        self.small_mode = not self.small_mode

    @on_main_thread
    def resize_full(self):
        if self.webview:
            self.webview.setFrame_(UIScreen.mainScreen().bounds())

    @on_main_thread
    def resize_small(self):
        if self.webview:
            screen = UIScreen.mainScreen().bounds()
            w, h = screen.size.width / 2, screen.size.height / 2
            x, y = screen.size.width - w, screen.size.height - h
            self.webview.setFrame_(((x, y), (w, h)))

    def get_current_url(self):
        if self.webview:
            js = "window.location.href"
            result = self.webview.stringByEvaluatingJavaScriptFromString_(ns(js))
            if result:
                return str(result)
        return None
