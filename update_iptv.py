#!/usr/bin/env python3
"""
IPTV Auto-updater (Multi-source + Stream Health Check + Smart Dedup)
- Gom 4 nguồn sạch theo thứ tự ưu tiên
- Kiểm tra trạng thái sống/chết của luồng phát trước khi gộp
- Quy đổi chuẩn hóa tvg-id xuyên nguồn (kể cả iptv-org .vn@hd/@sd)
- Tự động chuyển dự phòng (Failover) và tự bổ sung logo bị thiếu
"""

import re
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Final, Optional

import requests

# ──────────────────────────────────────────────────────────────────────
# 1. DANH SÁCH NGUỒN (Xếp theo thứ tự ưu tiên từ trên xuống dưới)
# ──────────────────────────────────────────────────────────────────────
SOURCES: Final[list[str]] = [
    "https://1.org.vn/vmttv",
    "https://raw.githubusercontent.com/quanlehong539/TVPub/patch-3/TVPub%20IPTV",
    "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    "https://dl.dropboxusercontent.com/s/o5vygit34v9ryly71gam4/coban66.m3u?rlkey=auyoon54hfubajt16nc7u7dbn&st=70gyvtcu&dl=0",
]

EPG_URL: Final[str] = "https://epg.io.vn/epg.xml"
OUTPUT_FILE: Final[str] = "http-iptv.m3u"
GLOBAL_TIMEOUT: Final[int] = 15
CHECK_TIMEOUT: Final[int] = 7
MAX_WORKERS: Final[int] = 20

HTTP_HEADERS: Final[dict[str, str]] = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    )
}

# ──────────────────────────────────────────────────────────────────────
# 2. REGEX & CHUẨN HÓA DỮ LIỆU
# ──────────────────────────────────────────────────────────────────────
_NORM_RE = re.compile(r"\s+")
_DEDUP_RE = re.compile(r"[\s\-._]+")
_BITRATE_RE = re.compile(r"(\d+(?:\.\d+)?)\s*mb(?:ps)?", re.I)
_TVG_AT_RE = re.compile(r"@.*$")
_EXTRA_TAG_RE = re.compile(r"\s*(?:\(\s*\d{3,4}[pi]\s*\)|\[[^\]]*\])", re.I)
_NOISE_RE = re.compile(
    r"[\s\-–|]*\b(?:fhd|full\s*hd|hd|sd|4k|8k|uhd|h\.?264|h\.?265|hevc|avc"
    r"|\d+(?:\.\d+)?\s*mbps|\d+\s*kbps)\b.*$",
    re.IGNORECASE,
)
_PIPE_RE = re.compile(r"\s*\|.*$")
_MULTI_SPACE_RE = re.compile(r"\s{2,}")
_TVG_ID_RE = re.compile(r'tvg-id="([^"]*)"')
_TVG_LOGO_RE = re.compile(r'tvg-logo="([^"]*)"')
_GROUP_TITLE_RE = re.compile(r'group-title="([^"]*)"')

_QUALITY_TIERS: Final[list[tuple[re.Pattern, int]]] = [
    (re.compile(r"\b8k\b", re.I), 80),
    (re.compile(r"\b4k\b|\buhd\b", re.I), 70),
    (re.compile(r"\bfhd\b|\bfull\s*hd\b|\b1080[pi]\b", re.I), 60),
    (re.compile(r"\bhd\b|\b720p\b", re.I), 50),
    (re.compile(r"\bsd\b|\b576p\b|\b480p\b", re.I), 20),
]


def _norm_key(s: str) -> str:
    return _NORM_RE.sub("", s).upper()


def _dedup_key(name: str) -> str:
    return _DEDUP_RE.sub("", name.lower())


TVG_ID_MAP: Final[dict[str, str]] = {
    # VTV (chuẩn vnepg + alias iptv-org)
    "vtv1": "vtv1hd",
    "vtv2": "vtv2hd",
    "vtv3": "vtv3hd",
    "vtv4": "vtv4hd",
    "vtv5": "vtv5hd",
    "vtv5taynambo": "vtv5hdtnb",
    "vtv5taynguyen": "vtv5hdtn",
    "vtv6": "vtv6hd",
    "vtv7": "vtv7hd",
    "vtv8": "vtv8hd",
    "vtv9": "vtv9hd",
    "vtv10": "vtv10hd",
    # HTV & HTVC (chuẩn vnepg + alias tiếng Anh từ iptv-org)
    "htv1": "htv1hd",
    "htv2": "htv2hd",
    "htv3": "htv3hd",
    "htv4": "htv4hd",
    "htv7": "htv7hd",
    "htv9": "htv9hd",
    "htvsports": "htvthethaohd",
    "htvcthethao": "htvthethaohd",
    "htvcmusic": "htvccanachd",
    "htvccanhachd": "htvccanachd",
    "htvctravelandlife": "htvcdulichhd",
    "htvcfamily": "htvcgiadinhhd",
    "htvcmovies": "htvcphimhd",
    "htvcwomen": "htvcphunuhd",
    "htvcpurevietnamese": "htvcthuanviethd",
    "htvcthuanviet": "htvcthuanviethd",
    "htvcplus": "htvcplushd",
    # Quốc Phòng / An Ninh
    "antvhd": "antv",
    "qpvnhd": "qpvn",
    # Địa phương alias
    "tayninhtv": "tayninh1",
    "dongthap": "dongthap1",
    "cantho": "cantho1",
    "lamdong": "lamdong1",
    "ltv": "laichau",
    "thvl1hd": "vinhlong1hd",
    "thvl1": "vinhlong1hd",
    "thvl2hd": "vinhlong2hd",
    "thvl2": "vinhlong2hd",
    "thvl3hd": "vinhlong3hd",
    "thvl3": "vinhlong3hd",
    "thvl4hd": "vinhlong4hd",
    "thvl4": "vinhlong4hd",
    "thvl5hd": "vinhlong5hd",
    "thvl5": "vinhlong5hd",
}


def normalize_tvg_id(raw_id: str) -> str:
    clean = raw_id.strip().lower()
    clean = _TVG_AT_RE.sub("", clean)
    if clean.endswith(".vn"):
        clean = clean[:-3]
    clean = clean.replace("-", "")
    return TVG_ID_MAP.get(clean, clean)


_CHANNEL_DATA: Final[dict[str, tuple[str, str]]] = {
    # VTV
    "vtv1hd": ("VTV1", "VTV"),
    "vtv2hd": ("VTV2", "VTV"),
    "vtv3hd": ("VTV3", "VTV"),
    "vtv4hd": ("VTV4", "VTV"),
    "vtv5hd": ("VTV5", "VTV"),
    "vtv5hdtnb": ("VTV5 Tây Nam Bộ", "VTV"),
    "vtv5hdtn": ("VTV5 Tây Nguyên", "VTV"),
    "vtv6hd": ("VTV6", "VTV"),
    "vtv7hd": ("VTV7", "VTV"),
    "vtv8hd": ("VTV8", "VTV"),
    "vtv9hd": ("VTV9", "VTV"),
    "vtv10hd": ("VTV10", "VTV"),
    "vietnamtoday": ("Vietnam Today", "VTV"),
    # HTV / HTVC
    "htv1hd": ("HTV1", "HTV"),
    "htv2hd": ("HTV2", "HTV"),
    "htv3hd": ("HTV3", "HTV"),
    "htv4hd": ("HTV4", "HTV"),
    "htv5": ("HTV5", "HTV"),
    "htv7hd": ("HTV7", "HTV"),
    "htv9hd": ("HTV9", "HTV"),
    "htvthethaohd": ("HTVC Thể Thao", "HTV"),
    "htvccanachd": ("HTVC Ca Nhạc", "HTV"),
    "htvcdulichhd": ("HTVC Du Lịch", "HTV"),
    "htvcgiadinhhd": ("HTVC Gia Đình", "HTV"),
    "htvcphimhd": ("HTVC Phim", "HTV"),
    "htvcphunuhd": ("HTVC Phụ Nữ", "HTV"),
    "htvcthuanviethd": ("HTVC Thuần Việt", "HTV"),
    "htvcplushd": ("HTVC+", "HTV"),
    # Quốc Phòng / An Ninh
    "antv": ("ANTV", "QDVN"),
    "qpvn": ("QPVN", "QDVN"),
    # Địa phương - Miền Bắc
    "hagiang": ("Hà Giang", "Hà Giang"),
    "tuyenquang": ("Tuyên Quang", "Tuyên Quang"),
    "caobang": ("Cao Bằng", "Cao Bằng"),
    "langson": ("Lạng Sơn", "Lạng Sơn"),
    "backan": ("Bắc Kạn", "Bắc Kạn"),
    "thainguyen": ("Thái Nguyên", "Thái Nguyên"),
    "quangninh1": ("Quảng Ninh 1", "Quảng Ninh"),
    "quangninh3": ("Quảng Ninh 3", "Quảng Ninh"),
    "bacgiang": ("Bắc Giang", "Bắc Giang"),
    "bacninh": ("Bắc Ninh", "Bắc Ninh"),
    "laocai": ("Lào Cai", "Lào Cai"),
    "yenbai": ("Yên Bái", "Yên Bái"),
    "phutho": ("Phú Thọ", "Phú Thọ"),
    "vinhphuc": ("Vĩnh Phúc", "Vĩnh Phúc"),
    "hanoi1": ("Hà Nội 1", "Hà Nội"),
    "hanoi2": ("Hà Nội 2", "Hà Nội"),
    "hoabinh": ("Hòa Bình", "Hòa Bình"),
    "sonla": ("Sơn La", "Sơn La"),
    "dienbien": ("Điện Biên", "Điện Biên"),
    "laichau": ("Lai Châu", "Lai Châu"),
    "haiphong": ("Hải Phòng", "Hải Phòng"),
    "haiphong3": ("Hải Phòng 3", "Hải Phòng"),
    "haiphongplus": ("Hải Phòng +", "Hải Phòng"),
    "haiduong": ("Hải Dương", "Hải Dương"),
    "hungyen": ("Hưng Yên", "Hưng Yên"),
    "thaibinh": ("Thái Bình", "Thái Bình"),
    "namdinh": ("Nam Định", "Nam Định"),
    "hanam": ("Hà Nam", "Hà Nam"),
    "ninhbinh": ("Ninh Bình", "Ninh Bình"),
    # Địa phương - Miền Trung
    "thanhhoa": ("Thanh Hóa", "Thanh Hóa"),
    "nghean": ("Nghệ An", "Nghệ An"),
    "hatinh": ("Hà Tĩnh", "Hà Tĩnh"),
    "quangbinh": ("Quảng Bình", "Quảng Bình"),
    "quangtri": ("Quảng Trị", "Quảng Trị"),
    "hue": ("Huế", "Thừa Thiên Huế"),
    "danang1": ("Đà Nẵng 1", "Đà Nẵng"),
    "danang2": ("Đà Nẵng 2", "Đà Nẵng"),
    "quangnam": ("Quảng Nam", "Quảng Nam"),
    "quangngai": ("Quảng Ngãi 1", "Quảng Ngãi"),
    "quangngai2": ("Quảng Ngãi 2", "Quảng Ngãi"),
    "binhdinh": ("Bình Định", "Bình Định"),
    "phuyen": ("Phú Yên", "Phú Yên"),
    "khanhhoa": ("Khánh Hòa", "Khánh Hòa"),
    "khanhhoa1": ("Khánh Hòa 1", "Khánh Hòa"),
    "khanhhoa2": ("Khánh Hòa 2", "Khánh Hòa"),
    "ninhthuan": ("Ninh Thuận", "Ninh Thuận"),
    "binhthuan": ("Bình Thuận", "Bình Thuận"),
    # Địa phương - Tây Nguyên
    "kontum": ("Kon Tum", "Kon Tum"),
    "gialai": ("Gia Lai", "Gia Lai"),
    "daklak": ("Đắk Lắk", "Đắk Lắk"),
    "daknong": ("Đắk Nông", "Đắk Nông"),
    "lamdong1": ("Lâm Đồng 1", "Lâm Đồng"),
    "lamdong2": ("Lâm Đồng 2", "Lâm Đồng"),
    # Địa phương - Miền Nam
    "binhphuoc": ("Bình Phước", "Bình Phước"),
    "tayninh1": ("Tây Ninh", "Tây Ninh"),
    "binhduong": ("Bình Dương", "Bình Dương"),
    "dongnai1": ("Đồng Nai 1", "Đồng Nai"),
    "dongnai2": ("Đồng Nai 2", "Đồng Nai"),
    "baria": ("Bà Rịa - Vũng Tàu", "Bà Rịa - Vũng Tàu"),
    "longan": ("Long An", "Long An"),
    "tiengiang": ("Tiền Giang", "Tiền Giang"),
    "bentre": ("Bến Tre", "Bến Tre"),
    "dongthap1": ("Đồng Tháp 1", "Đồng Tháp"),
    "dongthap2": ("Đồng Tháp 2", "Đồng Tháp"),
    "vinhlong1hd": ("Vĩnh Long 1", "Vĩnh Long"),
    "vinhlong2hd": ("Vĩnh Long 2", "Vĩnh Long"),
    "vinhlong3hd": ("Vĩnh Long 3", "Vĩnh Long"),
    "vinhlong4hd": ("Vĩnh Long 4", "Vĩnh Long"),
    "vinhlong5hd": ("Vĩnh Long 5", "Vĩnh Long"),
    "travinh": ("Trà Vinh", "Trà Vinh"),
    "angiang1": ("An Giang 1", "An Giang"),
    "angiang2": ("An Giang 2", "An Giang"),
    "angiang3": ("An Giang 3", "An Giang"),
    "kiengiang": ("Kiên Giang", "Kiên Giang"),
    "cantho1": ("Cần Thơ 1", "Cần Thơ"),
    "cantho2": ("Cần Thơ 2", "Cần Thơ"),
    "cantho3": ("Cần Thơ 3", "Cần Thơ"),
    "haugiang": ("Hậu Giang", "Hậu Giang"),
    "soctrang": ("Sóc Trăng", "Sóc Trăng"),
    "baclieu": ("Bạc Liêu", "Bạc Liêu"),
    "camau": ("Cà Mau", "Cà Mau"),
}

_KNOWN_IDS: Final[frozenset[str]] = frozenset(_CHANNEL_DATA)

_VTV_ORDER: Final[list[str]] = [
    "VTV1", "VTV2", "VTV3", "VTV4", "VTV5",
    "VTV5 Tây Nam Bộ", "VTV5 Tây Nguyên",
    "VTV6", "VTV7", "VTV8", "VTV9", "VTV10",
]
_HTV_ORDER: Final[list[str]] = [
    "HTV1", "HTV2", "HTV3", "HTV4", "HTV5", "HTV7", "HTV9",
    "HTVC Thể Thao", "HTVC Ca Nhạc", "HTVC Du Lịch",
    "HTVC Gia Đình", "HTVC Phim", "HTVC Phụ Nữ",
    "HTVC Thuần Việt", "HTVC+",
]
_PROVINCE_ORDER: Final[list[str]] = [
    "Hà Giang", "Tuyên Quang", "Cao Bằng", "Lạng Sơn", "Bắc Kạn", "Thái Nguyên",
    "Quảng Ninh", "Bắc Giang", "Bắc Ninh", "Lào Cai", "Yên Bái", "Phú Thọ",
    "Vĩnh Phúc", "Hà Nội", "Hòa Bình", "Sơn La", "Điện Biên", "Lai Châu",
    "Hải Phòng", "Hải Dương", "Hưng Yên", "Thái Bình", "Nam Định", "Hà Nam",
    "Ninh Bình", "Thanh Hóa", "Nghệ An", "Hà Tĩnh", "Quảng Bình", "Quảng Trị",
    "Thừa Thiên Huế", "Đà Nẵng", "Quảng Nam", "Quảng Ngãi", "Bình Định",
    "Phú Yên", "Khánh Hòa", "Ninh Thuận", "Bình Thuận", "Kon Tum", "Gia Lai",
    "Đắk Lắk", "Đắk Nông", "Lâm Đồng", "Bình Phước", "Tây Ninh", "Bình Dương",
    "Đồng Nai", "Bà Rịa - Vũng Tàu", "Long An", "Tiền Giang", "Bến Tre",
    "Đồng Tháp", "Vĩnh Long", "Trà Vinh", "An Giang", "Kiên Giang", "Cần Thơ",
    "Hậu Giang", "Sóc Trăng", "Bạc Liêu", "Cà Mau",
]

_GROUP_ORDER: Final[dict[str, int]] = {"VTV": 0, "HTV": 1, "LOCAL": 2, "QDVN": 3}
_VTV_IDX: Final[dict[str, int]] = {_norm_key(n): i for i, n in enumerate(_VTV_ORDER)}
_HTV_IDX: Final[dict[str, int]] = {_norm_key(n): i for i, n in enumerate(_HTV_ORDER)}
_PROVINCE_IDX: Final[dict[str, int]] = {p: i for i, p in enumerate(_PROVINCE_ORDER)}

_LABEL: Final[dict[str, str]] = {
    "VTV": "VTV",
    "HTV": "HTV",
    "LOCAL": "Địa phương",
    "QDVN": "Quốc Phòng",
}

_LOCAL_KEYWORDS: Final[frozenset[str]] = frozenset(
    ["địa phương", "dia phuong", "tỉnh", "tinh", "thiết yếu", "thiet yeu"]
)

_NOISE_NAMES: Final[frozenset[str]] = frozenset(
    [
        "SỰ KIỆN", "VTVPRIME", "FPT", "VOV", "VTVCAB",
        "SPOTV", "O2", "ĐỒNG NAI 3", "ĐNNRTV3", "VIETNAM TODAY",
    ]
)


@dataclass(slots=True)
class Channel:
    name: str
    url: str
    group_key: str
    province: str
    province_idx: int
    quality: tuple[int, float]
    source_idx: int
    tvg_id: str = ""
    tvg_logo: str = ""

    @property
    def group_label(self) -> str:
        return _LABEL[self.group_key]


def quality_score(raw: str) -> tuple[int, float]:
    tier = 40
    for pat, score in _QUALITY_TIERS:
        if pat.search(raw):
            tier = score
            break
    m = _BITRATE_RE.search(raw)
    return tier, float(m.group(1)) if m else 0.0


def fetch(url: str) -> Optional[str]:
    try:
        r = requests.get(url, timeout=GLOBAL_TIMEOUT, headers=HTTP_HEADERS)
        r.raise_for_status()
        return r.text
    except Exception as e:
        print(f"  ⚠  Lỗi tải {url}: {e}", file=sys.stderr)
        return None


def check_stream_health(url: str) -> tuple[int, str]:
    """
    Phân loại sức khỏe link:
      2 = ALIVE (HTTP 200 & phản hồi luồng hợp lệ)
      1 = 403-VN (Bị chặn IP nước ngoài / yêu cầu Referer, vẫn chạy ở VN)
      0 = DEAD (404, 5xx, Timeout, sập tên miền, hoặc trả về trang web HTML lỗi)
    """
    try:
        with requests.get(
            url,
            timeout=CHECK_TIMEOUT,
            headers=HTTP_HEADERS,
            stream=True,
            allow_redirects=True,
        ) as r:
            if r.status_code in (401, 403):
                return 1, "403-VN"
            if r.status_code >= 400:
                return 0, f"DEAD({r.status_code})"

            chunk = next(r.iter_content(chunk_size=512), b"").lstrip()
            low = chunk[:100].lower()
            if low.startswith(b"<!doctype") or low.startswith(b"<html"):
                return 0, "DEAD(HTML)"
            return 2, "ALIVE"
    except requests.exceptions.Timeout:
        return 0, "DEAD(Timeout)"
    except Exception:
        return 0, "DEAD(Err)"


def resolve_display_name(raw: str, tvg_id: str) -> str:
    if tvg_id:
        entry = _CHANNEL_DATA.get(tvg_id)
        if entry:
            return entry[0]
    s = _EXTRA_TAG_RE.sub("", raw).strip()
    s = _NOISE_RE.sub("", s).strip()
    s = _PIPE_RE.sub("", s).strip()
    return _MULTI_SPACE_RE.sub(" ", s) or raw.strip()


def _classify(tvg_id: str, src_grp: str) -> Optional[str]:
    grp = src_grp.lower()
    if "vtv" in grp:
        return "VTV"
    if "htv" in grp:
        return "HTV"
    if any(kw in grp for kw in _LOCAL_KEYWORDS):
        return "LOCAL"
    if "quốc phòng" in grp or "quoc phong" in grp or "antv" in grp:
        return "QDVN"

    if tvg_id in _KNOWN_IDS:
        tag = _CHANNEL_DATA[tvg_id][1]
        return tag if tag in ("VTV", "HTV", "QDVN") else "LOCAL"
    if tvg_id.startswith("vtv"):
        return "VTV"
    if tvg_id.startswith("htv"):
        return "HTV"
    return None


def _is_noise(tvg_id: str, upper_name: str) -> bool:
    return (
        tvg_id.startswith("on")
        or upper_name.startswith("ON ")
        or any(kw in upper_name for kw in _NOISE_NAMES)
    )


def parse_m3u(text: str, source_idx: int) -> list[Channel]:
    channels: list[Channel] = []
    current_extinf: Optional[str] = None

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#EXTINF"):
            current_extinf = line
            continue
        if line.startswith("#") or not current_extinf:
            continue

        extinf_line, current_extinf = current_extinf, None
        url = line

        m_id = _TVG_ID_RE.search(extinf_line)
        m_logo = _TVG_LOGO_RE.search(extinf_line)
        m_grp = _GROUP_TITLE_RE.search(extinf_line)

        tvg_id = normalize_tvg_id(m_id.group(1)) if m_id else ""
        tvg_logo = m_logo.group(1).strip() if m_logo else ""
        src_grp = m_grp.group(1).strip() if m_grp else ""
        raw_name = extinf_line.split(",", 1)[-1].strip() if "," in extinf_line else ""

        if not raw_name or _is_noise(tvg_id, raw_name.upper()):
            continue

        group_key = _classify(tvg_id, src_grp)
        if group_key is None:
            continue

        province = ""
        province_idx = 0
        if group_key == "LOCAL":
            entry = _CHANNEL_DATA.get(tvg_id)
            if not entry:
                continue
            province = entry[1]
            province_idx = _PROVINCE_IDX.get(province, 999)

        channels.append(
            Channel(
                name=resolve_display_name(raw_name, tvg_id),
                url=url,
                group_key=group_key,
                province=province,
                province_idx=province_idx,
                quality=quality_score(raw_name),
                source_idx=source_idx,
                tvg_id=tvg_id,
                tvg_logo=tvg_logo,
            )
        )

    return channels


def merge_with_health_check(lists: list[list[Channel]]) -> list[Channel]:
    all_candidates = [ch for lst in lists for ch in lst]
    unique_urls = list({ch.url.strip() for ch in all_candidates})

    print(f"\n🩺  Đang kiểm tra trạng thái {len(unique_urls)} link duy nhất...")
    health_map: dict[str, tuple[int, str]] = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        future_to_url = {pool.submit(check_stream_health, u): u for u in unique_urls}
        for fut in as_completed(future_to_url):
            u = future_to_url[fut]
            health_map[u] = fut.result()

    status_cnt = Counter(tier for tier, _ in health_map.values())
    print(
        f"    Kết quả: {status_cnt[2]} ALIVE | "
        f"{status_cnt[1]} 403-VN | "
        f"{status_cnt[0]} DEAD"
    )

    by_channel: dict[str, list[Channel]] = {}
    for ch in all_candidates:
        by_channel.setdefault(_dedup_key(ch.name), []).append(ch)

    selected: list[Channel] = []
    failover_logs: list[str] = []

    for _, candidates in by_channel.items():
        # Ưu tiên: Sức khỏe link -> Thứ tự nguồn ưu tiên -> Độ phân giải/bitrate
        ranked = sorted(
            candidates,
            key=lambda c: (
                health_map[c.url.strip()][0],
                -c.source_idx,
                c.quality[0],
                c.quality[1],
            ),
            reverse=True,
        )
        winner = ranked[0]
        _, win_label = health_map[winner.url.strip()]

        # Tự mượn logo chuẩn nếu nguồn thắng cuộc bị trống logo
        if not winner.tvg_logo:
            for c in sorted(candidates, key=lambda x: x.source_idx):
                if c.tvg_logo:
                    winner.tvg_logo = c.tvg_logo
                    break

        top_src_ch = min(candidates, key=lambda c: c.source_idx)
        top_tier, top_label = health_map[top_src_ch.url.strip()]
        if winner.url != top_src_ch.url and top_tier == 0:
            failover_logs.append(
                f"    ↪ {winner.name}: Nguồn #{top_src_ch.source_idx + 1} [{top_label}] "
                f"→ chuyển sang Nguồn #{winner.source_idx + 1} [{win_label}]"
            )

        selected.append(winner)

    if failover_logs:
        print("\n🔄  Tự động chuyển dự phòng (Failover):")
        for line in failover_logs[:25]:
            print(line)
        if len(failover_logs) > 25:
            print(f"    ... và {len(failover_logs) - 25} kênh khác.")

    return selected


def sort_channels(channels: list[Channel]) -> list[Channel]:
    def key(ch: Channel) -> tuple:
        g = _GROUP_ORDER[ch.group_key]
        if ch.group_key == "VTV":
            return (g, _VTV_IDX.get(_norm_key(ch.name), 999), ch.name)
        if ch.group_key == "HTV":
            return (g, _HTV_IDX.get(_norm_key(ch.name), 999), ch.name)
        if ch.group_key == "LOCAL":
            return (g, ch.province_idx, ch.name)
        return (g, 0, ch.name)

    return sorted(channels, key=key)


def write_m3u(channels: list[Channel], path: str) -> None:
    try:
        with open(path, "w", encoding="utf-8") as f:
            f.write(f'#EXTM3U url-tvg="{EPG_URL}"\n')
            f.write(f'#EXTM3U x-tvg-url="{EPG_URL}"\n')
            for src in SOURCES:
                f.write(f"#EXTM3U-SOURCE:{src}\n")
            for ch in channels:
                f.write(
                    f'#EXTINF:-1 tvg-id="{ch.tvg_id}" '
                    f'tvg-logo="{ch.tvg_logo}" '
                    f'group-title="{ch.group_label}",{ch.name}\n'
                    f"{ch.url}\n"
                )
        print(f"\n✅  Đã ghi {len(channels)} kênh → {path}")
    except IOError as e:
        print(f"❌  Lỗi ghi file {path}: {e}", file=sys.stderr)
        sys.exit(1)


def main() -> None:
    print(f"📡  EPG: {EPG_URL}")

    processed: list[list[Channel]] = []
    for idx, src in enumerate(SOURCES):
        print(f"\n[{idx + 1}/{len(SOURCES)}] Tải: {src}")
        text = fetch(src)
        if not text or "#EXTM3U" not in text:
            print("  ⚠  Bỏ qua (không tải được hoặc không phải M3U hợp lệ)")
            continue
        parsed = parse_m3u(text, source_idx=idx)
        print(f"     Nhận diện {len(parsed)} kênh TV")
        if parsed:
            processed.append(parsed)

    if not processed:
        print("❌  Không có nguồn nào hoạt động.", file=sys.stderr)
        sys.exit(1)

    final = sort_channels(merge_with_health_check(processed))

    gcnt = Counter(ch.group_key for ch in final)
    print(
        f"📋  VTV: {gcnt['VTV']} | HTV: {gcnt['HTV']} "
        f"| Địa phương: {gcnt['LOCAL']} "
        f"| Quốc Phòng: {gcnt['QDVN']} "
        f"| Tổng: {len(final)}"
    )

    write_m3u(final, OUTPUT_FILE)


if __name__ == "__main__":
    main()
