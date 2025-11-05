# file_bed_server/main.py
import base64
import os
import uuid_utils as uuid
import time
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import logging
from apscheduler.schedulers.background import BackgroundScheduler

# --- 加载 .env 文件 ---
try:
    from dotenv import load_dotenv
    env_path = Path('.env')
    if env_path.exists():
        load_dotenv(dotenv_path=env_path, override=True)
        print(f"✅ [文件床] 已加载配置文件: {env_path.absolute()}")
    else:
        print("ℹ️  [文件床] 未找到 .env 配置文件，使用默认配置或系统环境变量")
except ImportError:
    print("⚠️ [文件床] 警告：python-dotenv 未安装，无法加载 .env 文件")
except Exception as e:
    print(f"⚠️ [文件床] 加载 .env 文件时出错: {e}")

# --- 基础配置 ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# --- 路径配置 ---
# 将上传目录定位到 main.py 文件的同级目录
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
UPLOAD_DIR = os.path.join(BASE_DIR, "uploads")

# --- 安全配置 ---
# API Key：从环境变量读取，留空表示不启用 API Key 验证
API_KEY = os.getenv('FILEBED_API_KEY', '').strip() or None
if not API_KEY:
    logger.warning("⚠️ 警告：未设置环境变量 FILEBED_API_KEY，API Key 验证已禁用！生产环境请务必设置！")

# 文件大小限制（MB）
MAX_FILE_SIZE_MB = int(os.getenv('MAX_FILE_SIZE_MB', '50'))  # 默认50MB
MAX_FILE_SIZE_BYTES = MAX_FILE_SIZE_MB * 1024 * 1024

# 允许的文件类型（MIME类型）
ALLOWED_CONTENT_TYPES = {
    'image/jpeg', 'image/jpg', 'image/png', 'image/gif',
    'image/webp', 'image/bmp', 'image/svg+xml'
}

# ✅ 修复SSRF：使用精确域名白名单，禁止通配符
# 支持通过环境变量自定义（逗号分隔）
ALLOWED_URL_DOMAINS = os.getenv('ALLOWED_URL_DOMAINS',
    # Cloudflare R2存储（仅允许特定模式）
    # 注意：不使用.*通配符，而是在代码中检查后缀
    'r2.cloudflarestorage.com,'  # 将在代码中检查是否为.r2.cloudflarestorage.com结尾
    'r2.dev,'  # 将在代码中检查是否为.r2.dev结尾
    # 其他可信CDN（精确域名）
    's3.amazonaws.com,'
    'cloudflare.com,'
    'imgur.com,'
    'i.imgur.com'
).split(',')

# ✅ 新增：允许的域名后缀（用于CDN子域名）
# 只允许特定的可信后缀模式
ALLOWED_DOMAIN_SUFFIXES = [
    '.r2.cloudflarestorage.com',  # Cloudflare R2存储
    '.r2.dev',  # Cloudflare R2公开访问
]

# URL最大长度
MAX_URL_LENGTH = int(os.getenv('MAX_URL_LENGTH', '2048'))

# 是否允许URL中使用IP地址（针对/upload_from_url接口的源URL验证）
# False（默认）：只允许域名，拒绝IP地址（推荐，防止SSRF）
# True：允许IP地址URL（仅在确实需要时启用）
# 注意：此配置不影响文件床服务本身的访问（服务监听0.0.0.0，可通过任何IP访问）
ALLOW_IP_ACCESS = os.getenv('ALLOW_IP_ACCESS', 'False').lower() == 'true'

# ⚠️ 持久化配置：禁用自动清理，保证聊天记录中的图片永久可访问
CLEANUP_ENABLED = os.getenv('CLEANUP_ENABLED', 'False').lower() == 'true'
CLEANUP_INTERVAL_MINUTES = 1440  # 清理任务运行频率（分钟，1440=1天）
FILE_MAX_AGE_MINUTES = 43200  # 文件最大保留时间（分钟，43200=30天，仅当CLEANUP_ENABLED=True时生效）

# ✅ 修复：并发控制 - 引用计数管理
from asyncio import Lock
from collections import defaultdict
download_locks = {}  # URL -> Lock映射
download_lock_refs = defaultdict(int)  # URL -> 引用计数
download_locks_lock = Lock()  # 保护locks字典的锁

# --- 速率限制配置 ---
# 启用速率限制
RATE_LIMIT_ENABLED = os.getenv('RATE_LIMIT_ENABLED', 'True').lower() == 'true'
# 时间窗口（秒）
RATE_LIMIT_WINDOW_SECONDS = int(os.getenv('RATE_LIMIT_WINDOW_SECONDS', '60'))
# 每个IP在时间窗口内的最大请求次数
RATE_LIMIT_MAX_REQUESTS = int(os.getenv('RATE_LIMIT_MAX_REQUESTS', '30'))

# 速率限制数据结构：IP -> [(timestamp1, timestamp2, ...)]
from collections import defaultdict
import threading
rate_limit_data = defaultdict(list)
rate_limit_lock = threading.Lock()

# --- 磁盘监控配置 ---
# 启用磁盘监控
DISK_MONITOR_ENABLED = os.getenv('DISK_MONITOR_ENABLED', 'True').lower() == 'true'
# 磁盘使用警告阈值（GB）
DISK_WARNING_THRESHOLD_GB = float(os.getenv('DISK_WARNING_THRESHOLD_GB', '8'))
# 磁盘使用拒绝阈值（GB）
DISK_REJECT_THRESHOLD_GB = float(os.getenv('DISK_REJECT_THRESHOLD_GB', '12'))
# 监控检查间隔（分钟）
DISK_CHECK_INTERVAL_MINUTES = int(os.getenv('DISK_CHECK_INTERVAL_MINUTES', '30'))

# 磁盘使用统计
disk_usage_stats = {
    'last_check': 0,
    'total_size_mb': 0,
    'file_count': 0,
    'warning_logged': False
}

# --- 清理函数 ---
def cleanup_old_files():
    """遍历上传目录并删除超过指定时间的文件。"""
    now = time.time()
    cutoff = now - (FILE_MAX_AGE_MINUTES * 60)
    
    logger.info(f"正在运行清理任务，删除早于 {datetime.fromtimestamp(cutoff).strftime('%Y-%m-%d %H:%M:%S')} 的文件...")
    
    deleted_count = 0
    try:
        for filename in os.listdir(UPLOAD_DIR):
            file_path = os.path.join(UPLOAD_DIR, filename)
            if os.path.isfile(file_path):
                try:
                    file_mtime = os.path.getmtime(file_path)
                    if file_mtime < cutoff:
                        os.remove(file_path)
                        logger.info(f"已删除过期文件: {filename}")
                        deleted_count += 1
                except OSError as e:
                    logger.error(f"删除文件 '{file_path}' 时出错: {e}")
    except Exception as e:
        logger.error(f"清理旧文件时发生未知错误: {e}", exc_info=True)

    if deleted_count > 0:
        logger.info(f"清理任务完成，共删除了 {deleted_count} 个文件。")
    else:
        logger.info("清理任务完成，没有找到需要删除的文件。")


# --- FastAPI 生命周期事件 ---
scheduler = BackgroundScheduler(timezone="UTC")

@asynccontextmanager
async def lifespan(app: FastAPI):
    """在服务器启动时启动后台任务，在关闭时停止。"""
    # 先启动调度器
    scheduler.start()
    
    # 再添加文件清理任务（仅当启用清理时）
    if CLEANUP_ENABLED:
        scheduler.add_job(cleanup_old_files, 'interval', minutes=CLEANUP_INTERVAL_MINUTES)
        logger.info(f"⚠️ 后台文件清理任务已启动，每 {CLEANUP_INTERVAL_MINUTES} 分钟运行一次，文件保留 {FILE_MAX_AGE_MINUTES} 分钟。")
    else:
        logger.info("✅ 文件自动清理已禁用，图片将永久保存（适用于聊天记录持久化）。")
    
    # 添加磁盘监控任务
    if DISK_MONITOR_ENABLED:
        scheduler.add_job(disk_monitor_job, 'interval', minutes=DISK_CHECK_INTERVAL_MINUTES)
        logger.info(f"💾 磁盘监控任务已启动，每 {DISK_CHECK_INTERVAL_MINUTES} 分钟检查一次")
        # 立即执行一次检查
        disk_monitor_job()
    
    # 速率限制状态
    if RATE_LIMIT_ENABLED:
        logger.info(f"🚦 速率限制已启用：每{RATE_LIMIT_WINDOW_SECONDS}秒最多{RATE_LIMIT_MAX_REQUESTS}个请求/IP")
    
    yield
    
    # 关闭调度器
    scheduler.shutdown()
    logger.info("后台任务已全部停止。")


app = FastAPI(lifespan=lifespan)

# --- 确保上传目录存在 ---
if not os.path.exists(UPLOAD_DIR):
    os.makedirs(UPLOAD_DIR)
    logger.info(f"上传目录 '{UPLOAD_DIR}' 已创建。")

# --- 文件哈希索引目录 ---
HASH_INDEX_DIR = os.path.join(BASE_DIR, "hash_index")
if not os.path.exists(HASH_INDEX_DIR):
    os.makedirs(HASH_INDEX_DIR)
    logger.info(f"哈希索引目录 '{HASH_INDEX_DIR}' 已创建。")

# --- 挂载静态文件目录以提供文件访问 ---
app.mount(f"/uploads", StaticFiles(directory=UPLOAD_DIR), name="uploads")

# --- Pydantic 模型定义 ---
class UploadRequest(BaseModel):
    file_name: str
    file_data: str # 接收完整的 base64 data URI
    api_key: str | None = None
    content_hash: str | None = None  # 可选的内容哈希（用于去重）

class UploadFromUrlRequest(BaseModel):
    url: str  # 图片URL
    api_key: str | None = None
    content_hash: str | None = None  # 可选的内容哈希（用于去重）

class HashQueryRequest(BaseModel):
    content_hash: str
    api_key: str | None = None

# --- 安全验证函数 ---
def validate_api_key(api_key: str | None) -> bool:
    """验证API Key"""
    if not API_KEY:
        return True  # 如果未配置API_KEY，则不验证
    return api_key == API_KEY

def validate_file_size(file_size: int) -> tuple[bool, str]:
    """
    验证文件大小
    
    Returns:
        (是否通过, 错误信息)
    """
    if file_size > MAX_FILE_SIZE_BYTES:
        return False, f"文件大小超过限制（{MAX_FILE_SIZE_MB}MB）"
    if file_size == 0:
        return False, "文件大小为0"
    return True, ""

def validate_content_type(content_type: str) -> tuple[bool, str]:
    """
    验证文件类型
    
    Returns:
        (是否通过, 错误信息)
    """
    # 移除charset等参数
    base_type = content_type.split(';')[0].strip().lower()
    
    if base_type not in ALLOWED_CONTENT_TYPES:
        return False, f"不支持的文件类型: {base_type}"
    return True, ""

def sanitize_filename(filename: str) -> str:
    """
    清理文件名，防止路径遍历攻击
    """
    # 移除路径分隔符
    filename = os.path.basename(filename)
    # 移除特殊字符
    import re
    filename = re.sub(r'[^\w\s.-]', '', filename)
    return filename[:255]  # 限制文件名长度

def validate_url(url: str) -> tuple[bool, str]:
    """
    ✅ 增强版：验证URL安全性，防止SSRF攻击
    
    安全检查：
    1. 协议限制（仅HTTP/HTTPS）
    2. IP地址检查（禁止内网IP）
    3. 域名白名单（精确匹配 + 后缀匹配）
    4. 端口限制（仅80/443）
    5. 路径遍历防护
    
    Returns:
        (是否通过, 错误信息)
    """
    from urllib.parse import urlparse
    import ipaddress
    
    # 1. 长度检查
    if len(url) > MAX_URL_LENGTH:
        return False, f"URL长度超过限制（{MAX_URL_LENGTH}字符）"
    
    # 2. 协议检查（只允许http/https）
    if not url.startswith(('http://', 'https://')):
        return False, "只支持HTTP/HTTPS协议"
    
    # 3. 路径遍历检查
    if '..' in url or '%2e%2e' in url.lower():
        return False, "URL包含路径遍历攻击特征"
    
    try:
        parsed = urlparse(url)
        hostname = parsed.hostname
        
        if not hostname:
            return False, "无效的URL格式"
        
        hostname_lower = hostname.lower()
        
        # 4. IP地址检查
        try:
            ip = ipaddress.ip_address(hostname)
            
            # ✅ 修复：禁止所有危险IP（内网、回环、保留地址等）
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
                return False, f"安全限制：禁止访问内网/本地IP地址（{hostname}）"
            
            # 禁止云元数据服务IP（169.254.x.x）
            if str(ip).startswith('169.254.'):
                return False, f"安全限制：禁止访问云元数据服务（{hostname}）"
            
            # 如果启用IP访问，允许公网IP
            if ALLOW_IP_ACCESS:
                logger.info(f"允许公网IP地址访问：{hostname}")
                return True, ""
            
            # 默认禁止IP访问
            return False, "安全策略：不允许使用IP地址，请使用域名"
            
        except ValueError:
            # 不是IP地址，继续域名检查
            pass
        
        # 5. 域名白名单检查（两步策略）
        domain_allowed = False
        
        # 步骤1：精确匹配
        if hostname_lower in ALLOWED_URL_DOMAINS:
            domain_allowed = True
            logger.debug(f"域名精确匹配通过：{hostname}")
        
        # 步骤2：后缀匹配（仅允许特定后缀）
        if not domain_allowed:
            for suffix in ALLOWED_DOMAIN_SUFFIXES:
                if hostname_lower.endswith(suffix):
                    # 额外检查：确保不是恶意前缀
                    # 例如：evil.com.r2.dev（伪造）vs xxx.r2.dev（合法）
                    prefix = hostname_lower[:-len(suffix)]
                    
                    # 不允许包含多个点的前缀（防止子域名欺骗）
                    # 允许：abc123.r2.dev
                    # 禁止：evil.com.r2.dev
                    if prefix.count('.') == 0:
                        domain_allowed = True
                        logger.debug(f"域名后缀匹配通过：{hostname}（后缀: {suffix}）")
                        break
        
        if not domain_allowed:
            return False, f"安全策略：域名不在白名单中（{hostname}）"
        
        # 6. 端口检查（禁止非标准端口，防止端口扫描）
        port = parsed.port
        if port and port not in [80, 443]:
            return False, f"安全限制：不允许使用非标准端口（{port}）"
        
        return True, ""
        
    except Exception as e:
        return False, f"URL解析失败：{str(e)}"

async def get_download_lock(url: str) -> Lock:
    """
    ✅ 修复：获取URL对应的下载锁（使用引用计数防止重复创建）
    """
    async with download_locks_lock:
        if url not in download_locks:
            download_locks[url] = Lock()
        # 增加引用计数
        download_lock_refs[url] += 1
        return download_locks[url]

async def release_download_lock(url: str):
    """
    ✅ 修复：释放URL对应的下载锁（引用计数归零时清理）
    """
    async with download_locks_lock:
        if url in download_locks:
            # 减少引用计数
            download_lock_refs[url] -= 1
            # 只有引用计数归零时才删除锁
            if download_lock_refs[url] <= 0:
                del download_locks[url]
                del download_lock_refs[url]
                logger.debug(f"已释放下载锁（引用计数归零）：{url[:50]}...")
            else:
                logger.debug(f"下载锁引用计数：{url[:50]}... = {download_lock_refs[url]}")

# --- 速率限制函数 ---
def check_rate_limit(client_ip: str) -> tuple[bool, str]:
    """
    检查客户端IP是否超过速率限制
    
    Returns:
        (是否允许, 错误信息)
    """
    if not RATE_LIMIT_ENABLED:
        return True, ""
    
    current_time = time.time()
    window_start = current_time - RATE_LIMIT_WINDOW_SECONDS
    
    with rate_limit_lock:
        # 获取该IP的请求历史
        requests = rate_limit_data[client_ip]
        
        # 清理过期的请求记录
        rate_limit_data[client_ip] = [ts for ts in requests if ts > window_start]
        
        # 检查是否超过限制
        if len(rate_limit_data[client_ip]) >= RATE_LIMIT_MAX_REQUESTS:
            return False, f"速率限制：每{RATE_LIMIT_WINDOW_SECONDS}秒最多{RATE_LIMIT_MAX_REQUESTS}个请求"
        
        # 记录本次请求
        rate_limit_data[client_ip].append(current_time)
        
        return True, ""

def get_client_ip(request: Request) -> str:
    """获取客户端真实IP地址"""
    # 优先从X-Forwarded-For获取（支持代理）
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        # 取第一个IP（客户端IP）
        return forwarded.split(",")[0].strip()
    
    # 其次从X-Real-IP获取
    real_ip = request.headers.get("X-Real-IP")
    if real_ip:
        return real_ip
    
    # 最后使用request.client.host
    return request.client.host if request.client else "unknown"

# --- 磁盘监控函数 ---
def calculate_directory_size(directory: str) -> tuple[float, int]:
    """
    计算目录总大小和文件数量
    
    Returns:
        (总大小MB, 文件数量)
    """
    total_size = 0
    file_count = 0
    
    try:
        for entry in os.scandir(directory):
            if entry.is_file():
                total_size += entry.stat().st_size
                file_count += 1
    except Exception as e:
        logger.error(f"计算目录大小时出错: {e}")
    
    return total_size / (1024 * 1024), file_count  # 转换为MB

def check_disk_usage() -> tuple[bool, str, dict]:
    """
    检查磁盘使用情况
    
    Returns:
        (是否允许上传, 警告/错误信息, 统计信息)
    """
    if not DISK_MONITOR_ENABLED:
        return True, "", {}
    
    current_time = time.time()
    
    # 如果距离上次检查时间太短，使用缓存结果
    if current_time - disk_usage_stats['last_check'] < 60:  # 1分钟内使用缓存
        size_gb = disk_usage_stats['total_size_mb'] / 1024
        if size_gb >= DISK_REJECT_THRESHOLD_GB:
            return False, f"磁盘空间不足：已使用{size_gb:.2f}GB（限制{DISK_REJECT_THRESHOLD_GB}GB）", disk_usage_stats
        return True, "", disk_usage_stats
    
    # 重新计算磁盘使用
    total_size_mb, file_count = calculate_directory_size(UPLOAD_DIR)
    size_gb = total_size_mb / 1024
    
    # 更新统计
    disk_usage_stats.update({
        'last_check': current_time,
        'total_size_mb': total_size_mb,
        'file_count': file_count
    })
    
    # 检查是否超过拒绝阈值
    if size_gb >= DISK_REJECT_THRESHOLD_GB:
        logger.error(f"❌ 磁盘空间不足！已使用 {size_gb:.2f}GB / {DISK_REJECT_THRESHOLD_GB}GB，拒绝新上传")
        return False, f"磁盘空间不足：已使用{size_gb:.2f}GB（限制{DISK_REJECT_THRESHOLD_GB}GB）", disk_usage_stats
    
    # 检查是否超过警告阈值
    if size_gb >= DISK_WARNING_THRESHOLD_GB:
        if not disk_usage_stats['warning_logged']:
            logger.warning(f"⚠️ 磁盘使用警告！已使用 {size_gb:.2f}GB / {DISK_WARNING_THRESHOLD_GB}GB（拒绝阈值: {DISK_REJECT_THRESHOLD_GB}GB）")
            disk_usage_stats['warning_logged'] = True
    else:
        # 使用量降低后重置警告标志
        disk_usage_stats['warning_logged'] = False
    
    logger.info(f"💾 磁盘使用情况：{size_gb:.2f}GB，{file_count}个文件")
    
    return True, "", disk_usage_stats

def disk_monitor_job():
    """定期磁盘监控任务"""
    if not DISK_MONITOR_ENABLED:
        return
    
    logger.info("🔍 运行磁盘监控检查...")
    check_disk_usage()

# --- 辅助函数 ---
def get_hash_index_path(content_hash: str) -> str:
    """获取哈希索引文件路径"""
    return os.path.join(HASH_INDEX_DIR, f"{content_hash}.txt")

def save_hash_index(content_hash: str, filename: str):
    """保存哈希到文件名的映射"""
    try:
        index_path = get_hash_index_path(content_hash)
        with open(index_path, 'w', encoding='utf-8') as f:
            f.write(filename)
        logger.debug(f"已保存哈希索引: {content_hash} -> {filename}")
    except Exception as e:
        logger.error(f"保存哈希索引失败: {e}")

def query_hash_index(content_hash: str) -> str | None:
    """查询哈希对应的文件名"""
    try:
        index_path = get_hash_index_path(content_hash)
        if os.path.exists(index_path):
            with open(index_path, 'r', encoding='utf-8') as f:
                filename = f.read().strip()
            # 验证文件是否存在
            file_path = os.path.join(UPLOAD_DIR, filename)
            if os.path.exists(file_path):
                return filename
            else:
                # 文件已被删除，清理索引
                try:
                    os.remove(index_path)
                except Exception:
                    pass
        return None
    except Exception as e:
        logger.error(f"查询哈希索引失败: {e}")
        return None

# --- API 端点 ---
@app.post("/query")
async def query_by_hash(request: HashQueryRequest, http_request: Request):
    """
    根据内容哈希查询文件是否已存在，返回完整的访问URL
    
    注意：返回的URL使用请求时的host，确保客户端可访问
    """
    # 速率限制检查
    client_ip = get_client_ip(http_request)
    is_allowed, error_msg = check_rate_limit(client_ip)
    if not is_allowed:
        raise HTTPException(status_code=429, detail=error_msg)
    
    # 简单的 API Key 认证
    if API_KEY and request.api_key != API_KEY:
        raise HTTPException(status_code=401, detail="无效的 API Key")
    
    try:
        filename = query_hash_index(request.content_hash)
        if filename:
            # 构造完整的访问URL（使用请求的host，确保与上传接口一致）
            base_url = str(http_request.base_url).rstrip('/')
            file_url = f"{base_url}/uploads/{filename}"
            
            logger.info(f"查询到已存在文件: 哈希={request.content_hash[:16]}..., URL={file_url}")
            
            return JSONResponse(
                status_code=200,
                content={
                    "exists": True,
                    "filename": filename,
                    "url": file_url
                }
            )
        else:
            logger.debug(f"未找到匹配文件: 哈希={request.content_hash[:16]}...")
            return JSONResponse(
                status_code=200,
                content={"exists": False}
            )
    except Exception as e:
        logger.error(f"查询哈希时发生错误: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"内部服务器错误: {e}")

@app.post("/upload_from_url")
async def upload_from_url(request: UploadFromUrlRequest, http_request: Request):
    """
    从URL下载图片并保存，返回可访问的 URL。
    优化版本：减少中间传输，直接在文件床下载。
    
    安全特性：
    - SSRF防护：域名白名单、禁止内网IP
    - 并发控制：防止重复下载
    - 文件验证：类型、大小检查
    - 速率限制：防止滥用
    - 磁盘监控：防止存储溢出
    """
    # 速率限制检查
    client_ip = get_client_ip(http_request)
    is_allowed, error_msg = check_rate_limit(client_ip)
    if not is_allowed:
        raise HTTPException(status_code=429, detail=error_msg)
    
    # 磁盘使用检查
    is_allowed, error_msg, stats = check_disk_usage()
    if not is_allowed:
        raise HTTPException(status_code=507, detail=error_msg)
    
    # API Key 验证
    if not validate_api_key(request.api_key):
        logger.warning(f"upload_from_url: API Key验证失败，来自IP: {client_ip}")
        raise HTTPException(status_code=401, detail="无效的 API Key")
    
    url = request.url
    logger.info(f"upload_from_url: 收到URL下载请求，URL前80字符: {url[:80]}...")
    
    # URL安全验证（SSRF防护）
    is_valid, error_msg = validate_url(url)
    if not is_valid:
        logger.warning(f"upload_from_url: URL验证失败 - {error_msg}, URL: {url[:80]}...")
        raise HTTPException(status_code=400, detail=f"URL验证失败：{error_msg}")
    
    # 获取并发锁（防止重复下载）
    lock = await get_download_lock(url)
    
    try:
        async with lock:
            import aiohttp
            import hashlib
            
            logger.info(f"开始从URL下载图片：{url[:80]}...")
            
            # 1. 如果提供了content_hash，先检查是否已存在
            if request.content_hash:
                existing_filename = query_hash_index(request.content_hash)
                if existing_filename:
                    logger.info(f"检测到重复图片（哈希: {request.content_hash[:16]}...），返回已有文件：{existing_filename}")
                    return JSONResponse(
                        status_code=200,
                        content={
                            "success": True,
                            "filename": existing_filename,
                            "is_duplicate": True,
                            "content_hash": request.content_hash
                        }
                    )
            
            # 2. 下载图片（流式读取，避免内存耗尽）
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as response:
                    if response.status != 200:
                        raise HTTPException(status_code=400, detail=f"下载图片失败：HTTP {response.status}")
                    
                    # 获取Content-Type并验证
                    content_type = response.headers.get('Content-Type', 'image/png')
                    if ';' in content_type:
                        content_type = content_type.split(';')[0]
                    
                    is_valid, error_msg = validate_content_type(content_type)
                    if not is_valid:
                        raise HTTPException(status_code=400, detail=error_msg)
                    
                    # 先检查Content-Length（如果有）
                    content_length = response.headers.get('Content-Length')
                    if content_length:
                        try:
                            size = int(content_length)
                            is_valid, error_msg = validate_file_size(size)
                            if not is_valid:
                                raise HTTPException(status_code=400, detail=error_msg)
                        except ValueError:
                            pass
                    
                    # 流式读取文件数据，限制最大大小
                    file_data = bytearray()
                    async for chunk in response.content.iter_chunked(8192):
                        file_data.extend(chunk)
                        # 实时检查大小
                        if len(file_data) > MAX_FILE_SIZE_BYTES:
                            raise HTTPException(status_code=400, detail=f"文件大小超过限制（{MAX_FILE_SIZE_MB}MB）")
                    
                    file_data = bytes(file_data)
                    
                    # 最终验证文件大小
                    is_valid, error_msg = validate_file_size(len(file_data))
                    if not is_valid:
                        raise HTTPException(status_code=400, detail=error_msg)
            
            # 3. 计算内容哈希（用于去重）
            content_hash = hashlib.sha256(file_data).hexdigest()
            
            # 4. 再次检查是否已存在（下载后再检查一次）
            existing_filename = query_hash_index(content_hash)
            if existing_filename:
                logger.info(f"下载后检测到重复图片（哈希: {content_hash[:16]}...），返回已有文件：{existing_filename}")
                return JSONResponse(
                    status_code=200,
                    content={
                        "success": True,
                        "filename": existing_filename,
                        "is_duplicate": True,
                        "content_hash": content_hash
                    }
                )
            
            # 5. 生成唯一文件名
            import mimetypes
            guessed_extension = mimetypes.guess_extension(content_type)
            file_extension = guessed_extension if guessed_extension else '.png'
            
            unique_filename = f"{uuid.uuid7()}{file_extension}"
            file_path = os.path.join(UPLOAD_DIR, unique_filename)
            
            # 6. 保存文件
            with open(file_path, "wb") as f:
                f.write(file_data)
            
            # 7. 保存哈希索引
            save_hash_index(content_hash, unique_filename)
            
            logger.info(f"图片已成功保存：{unique_filename}（大小: {len(file_data)} 字节，哈希: {content_hash[:16]}...）")
            
            return JSONResponse(
                status_code=200,
                content={
                    "success": True,
                    "filename": unique_filename,
                    "is_duplicate": False,
                    "content_hash": content_hash
                }
            )
            
    except aiohttp.ClientError as e:
        logger.error(f"下载图片时出错：{e}")
        raise HTTPException(status_code=400, detail=f"下载图片失败：{str(e)}")
    except Exception as e:
        logger.error(f"处理上传请求时发生未知错误：{e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"内部服务器错误：{e}")
    finally:
        # 清理下载锁
        await release_download_lock(url)

@app.post("/upload")
async def upload_file(request: UploadRequest, http_request: Request):
    """
    接收 base64 编码的文件并保存，返回可访问的 URL。
    支持基于内容哈希的去重。
    """
    # 速率限制检查
    client_ip = get_client_ip(http_request)
    is_allowed, error_msg = check_rate_limit(client_ip)
    if not is_allowed:
        raise HTTPException(status_code=429, detail=error_msg)
    
    # 磁盘使用检查
    is_allowed, error_msg, stats = check_disk_usage()
    if not is_allowed:
        raise HTTPException(status_code=507, detail=error_msg)
    
    # 简单的 API Key 认证
    if API_KEY and request.api_key != API_KEY:
        raise HTTPException(status_code=401, detail="无效的 API Key")

    try:
        # 0. 如果提供了content_hash，先检查是否已存在
        if request.content_hash:
            existing_filename = query_hash_index(request.content_hash)
            if existing_filename:
                logger.info(f"检测到重复文件（哈希: {request.content_hash[:16]}...），返回已存在的文件: {existing_filename}")
                return JSONResponse(
                    status_code=200,
                    content={"success": True, "filename": existing_filename, "is_duplicate": True}
                )
        
        # 1. 解析 base64 data URI
        header, encoded_data = request.file_data.split(',', 1)
        
        # 2. 解码 base64 数据
        file_data = base64.b64decode(encoded_data)
        
        # 3. 生成唯一文件名以避免冲突
        file_extension = os.path.splitext(request.file_name)[1]
        if not file_extension:
            # 尝试从 header 中获取 mime 类型来猜测扩展名
            import mimetypes
            mime_type = header.split(';')[0].split(':')[1]
            guessed_extension = mimetypes.guess_extension(mime_type)
            file_extension = guessed_extension if guessed_extension else '.bin'

        unique_filename = f"{uuid.uuid7()}{file_extension}"
        file_path = os.path.join(UPLOAD_DIR, unique_filename)

        # 4. 保存文件
        with open(file_path, "wb") as f:
            f.write(file_data)
        
        # 5. 如果提供了content_hash，保存哈希索引
        if request.content_hash:
            save_hash_index(request.content_hash, unique_filename)
        
        # 6. 返回成功信息和唯一文件名
        logger.info(f"文件 '{request.file_name}' 已成功保存为 '{unique_filename}'。")
        
        return JSONResponse(
            status_code=200,
            content={"success": True, "filename": unique_filename, "is_duplicate": False}
        )

    except (ValueError, IndexError) as e:
        logger.error(f"解析 base64 数据时出错: {e}")
        raise HTTPException(status_code=400, detail=f"无效的 base64 data URI 格式: {e}")
    except Exception as e:
        logger.error(f"处理文件上传时发生未知错误: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"内部服务器错误: {e}")

@app.get("/")
def read_root():
    return {"message": "LMArena Bridge 文件床服务器正在运行。"}

@app.get("/stats")
async def get_stats(http_request: Request, api_key: str = None):
    """
    获取服务器统计信息（需要API Key）
    """
    # API Key 认证
    if not validate_api_key(api_key):
        raise HTTPException(status_code=401, detail="无效的 API Key")
    
    # 获取最新的磁盘使用情况
    _, _, disk_stats = check_disk_usage()
    
    return JSONResponse(
        status_code=200,
        content={
            "disk_usage": {
                "total_size_gb": disk_stats.get('total_size_mb', 0) / 1024,
                "file_count": disk_stats.get('file_count', 0),
                "warning_threshold_gb": DISK_WARNING_THRESHOLD_GB,
                "reject_threshold_gb": DISK_REJECT_THRESHOLD_GB,
                "monitor_enabled": DISK_MONITOR_ENABLED
            },
            "rate_limit": {
                "enabled": RATE_LIMIT_ENABLED,
                "window_seconds": RATE_LIMIT_WINDOW_SECONDS,
                "max_requests": RATE_LIMIT_MAX_REQUESTS,
                "active_ips": len(rate_limit_data)
            },
            "security": {
                "cleanup_enabled": CLEANUP_ENABLED,
                "max_file_size_mb": MAX_FILE_SIZE_MB,
                "allowed_domains_count": len([d for d in ALLOWED_URL_DOMAINS if d.strip()])
            }
        }
    )

# --- 主程序入口 ---
if __name__ == "__main__":
    import uvicorn
    logger.info("🚀 文件床服务器正在启动...")
    logger.info("   - 监听地址: http://127.0.0.1:5180")
    logger.info(f"   - 上传端点: http://127.0.0.1:5180/upload")
    logger.info(f"   - 文件访问路径: /uploads")
    uvicorn.run(app, host="0.0.0.0", port=5180)