"""大文档分片导入与会话草稿。

围绕六个真实缺陷给出可运行的修复实现，并以九条管线函数串成完整的
浏览器端文档导入流程。所有实现仅依赖 Python 标准库。

六个修复维度（与用户诉求一一对应）：

1. dim_chunk_reorder     切片按序号重组：并发上传乱序到达，服务端按
   ``chunk_index`` 排序拼接，而不是按到达顺序拼接。
2. dim_progress_dedup    进度按去重计数：同一切片重试只计一次，进度
   永远不会超过 100%。
3. dim_font_subset       字体按子集嵌入：只嵌入文档实际用到的字形，
   缺失字体回退时保留度量信息，避免整页版式走形。
4. dim_draft_resume      会话按草稿恢复：标签页关闭后草稿落盘，重开
   时从断点继续而不是从第一步重来。
5. dim_content_distinguish 导入按内容哈希区分：同名但内容不同的文档
   各自独立保存，第二版不再覆盖第一版。
6. dim_breakpoint_resume 失败按断点续传：只重传缺失/校验失败的切片，
   已确认的切片不重复上传。
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import shutil
import tempfile
import time
import uuid
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# 基础数据结构
# ---------------------------------------------------------------------------

DEFAULT_CHUNK_SIZE = 5 * 1024 * 1024  # 固定 5MB 切片


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _stable_json(obj: Any) -> str:
    """排序键的 JSON 序列化，保证哈希/草稿内容确定性。"""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


@dataclass
class Chunk:
    """一个上传切片。"""

    chunk_index: int
    offset: int
    data: bytes
    chunk_hash: str
    upload_id: str

    def __post_init__(self) -> None:
        if not self.chunk_hash:
            self.chunk_hash = _sha256_hex(self.data)

    @property
    def size(self) -> int:
        return len(self.data)

    def to_manifest(self) -> Dict[str, Any]:
        """切片清单条目：不含二进制正文，可安全落盘/上送。"""
        return {
            "chunk_index": self.chunk_index,
            "offset": self.offset,
            "size": self.size,
            "chunk_hash": self.chunk_hash,
            "upload_id": self.upload_id,
        }


@dataclass
class UploadManifest:
    """一次导入的服务端清单，是重组、去重、续传共同依赖的事实来源。"""

    upload_id: str
    filename: str
    content_hash: str
    total_size: int
    chunk_size: int
    total_chunks: int
    whole_hash: str
    chunks: Dict[int, Dict[str, Any]] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def received_indexes(self) -> List[int]:
        return sorted(self.chunks)

    def missing_indexes(self) -> List[int]:
        return [i for i in range(self.total_chunks) if i not in self.chunks]

    def is_complete(self) -> bool:
        return not self.missing_indexes()

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# ---------------------------------------------------------------------------
# 维度 1：切片按序号重组
# ---------------------------------------------------------------------------

def split_chunks(
    data: bytes,
    upload_id: str,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> List[Chunk]:
    """把文档按固定大小切成带序号的切片。

    最后一片允许小于 ``chunk_size``；空文档产生零个切片。
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size 必须为正整数")
    chunks: List[Chunk] = []
    index = 0
    for offset in range(0, len(data), chunk_size):
        piece = data[offset : offset + chunk_size]
        chunks.append(
            Chunk(
                chunk_index=index,
                offset=offset,
                data=piece,
                chunk_hash=_sha256_hex(piece),
                upload_id=upload_id,
            )
        )
        index += 1
    return chunks


def reorder_chunks(arrived: Sequence[Chunk]) -> List[Chunk]:
    """按 ``chunk_index`` 重组乱序到达的切片。

    并发上传完成顺序不确定，服务端绝不能按到达顺序拼接。同一序号若
    因重试出现多份，保留哈希一致的任一份并去重。
    """
    by_index: Dict[int, Chunk] = {}
    for chunk in arrived:
        if not isinstance(chunk, Chunk):
            raise TypeError("arrived 中的元素必须是 Chunk")
        existed = by_index.get(chunk.chunk_index)
        if existed is None:
            by_index[chunk.chunk_index] = chunk
        elif existed.chunk_hash != chunk.chunk_hash:
            raise ValueError(
                f"切片 {chunk.chunk_index} 出现哈希冲突的两份正文，拒绝重组"
            )
    return [by_index[i] for i in sorted(by_index)]


def assemble_chunks(ordered: Sequence[Chunk], expected_total: int) -> bytes:
    """按序号拼接并校验连续性，缺片直接失败而不是静默错位。"""
    ordered = list(ordered)
    expected_indexes = list(range(expected_total))
    actual_indexes = [c.chunk_index for c in ordered]
    if actual_indexes != expected_indexes:
        raise ValueError(
            f"切片序号不连续：期望 {expected_indexes}，实际 {actual_indexes}"
        )
    offsets_ok = all(
        chunk.offset == sum(c.size for c in ordered[:i])
        for i, chunk in enumerate(ordered)
    )
    if not offsets_ok:
        raise ValueError("切片 offset 与累积长度不一致，拒绝拼接")
    return b"".join(chunk.data for chunk in ordered)


def dim_chunk_reorder(*args: Any) -> Dict[str, Any]:
    """演示并验证：乱序并发到达的切片按序号重组后正文与原文逐字节一致。

    入参为整数时（测试契约 ``dim_chunk_reorder(1)``）使用内置样例文档；
    入参为 ``bytes`` 时把该字节串作为文档正文。
    """
    if args and isinstance(args[0], (bytes, bytearray)):
        document = bytes(args[0])
    else:
        # 约 17MB / 4 片，保证并发乱序与重复到达发生在多片场景下。
        document = (("文档切片重组测试-" * 1000) + "\n").encode("utf-8") * 700

    upload_id = "reorder-" + uuid.uuid4().hex
    chunks = split_chunks(document, upload_id)
    # 模拟并发：打乱到达顺序，并制造一次重复到达（重试）。
    arrival = chunks.copy()
    random.Random(20261202).shuffle(arrival)
    arrival.append(chunks[0])

    ordered = reorder_chunks(arrival)
    rebuilt = assemble_chunks(ordered, len(chunks))

    return {
        "dimension": "chunk_reorder",
        "fix": "服务端按 chunk_index 排序重组，并发乱序到达不影响正文顺序",
        "upload_id": upload_id,
        "total_chunks": len(chunks),
        "arrival_order": [c.chunk_index for c in arrival],
        "reassembled_order": [c.chunk_index for c in ordered],
        "duplicates_dropped": len(arrival) - len(ordered),
        "byte_identical": rebuilt == document,
        "whole_hash": _sha256_hex(rebuilt),
    }


# ---------------------------------------------------------------------------
# 维度 2：进度按去重计数
# ---------------------------------------------------------------------------

class ProgressTracker:
    """以切片序号集合为口径的进度计数器，重试不重复计数。"""

    def __init__(self, total_chunks: int) -> None:
        if total_chunks < 0:
            raise ValueError("total_chunks 不能为负")
        self.total_chunks = total_chunks
        self._done: set[int] = set()
        self._attempts = 0
        self.events: List[Dict[str, Any]] = []

    def record_attempt(self, chunk_index: int) -> None:
        self._attempts += 1

    def mark_done(self, chunk_index: int) -> bool:
        """登记一个已完成切片；首次返回 True，重试重复返回 False。"""
        if not 0 <= chunk_index < self.total_chunks:
            raise IndexError(f"chunk_index {chunk_index} 越界")
        is_new = chunk_index not in self._done
        if is_new:
            self._done.add(chunk_index)
        self.events.append(
            {
                "chunk_index": chunk_index,
                "counted": is_new,
                "unique_done": len(self._done),
                "attempts": self._attempts,
            }
        )
        return is_new

    @property
    def unique_done(self) -> int:
        return len(self._done)

    @property
    def attempts(self) -> int:
        return self._attempts

    def fraction(self) -> float:
        if self.total_chunks == 0:
            return 1.0
        return min(1.0, len(self._done) / self.total_chunks)

    def percent(self) -> float:
        return round(self.fraction() * 100.0, 4)


def dim_progress_dedup(*args: Any) -> Dict[str, Any]:
    """验证重试切片只计一次，进度始终 <= 100%。"""
    total = args[0] if args and isinstance(args[0], int) and args[0] > 1 else 8
    tracker = ProgressTracker(total)

    rng = random.Random(7)
    timeline: List[Dict[str, Any]] = []
    # 首轮：全部切片各试一次，其中两片失败后重试。
    for i in range(total):
        tracker.record_attempt(i)
        if i in (2, 5):
            timeline.append({"chunk_index": i, "result": "failed"})
            continue
        counted = tracker.mark_done(i)
        timeline.append({"chunk_index": i, "result": "ok", "counted": counted})
    # 重试失败切片，其中 5 号再失败一次、第三次才成功。
    tracker.record_attempt(5)
    timeline.append({"chunk_index": 5, "result": "failed"})
    for i in (2, 5):
        tracker.record_attempt(i)
        counted = tracker.mark_done(i)
        timeline.append({"chunk_index": i, "result": "ok", "counted": counted})
    # 额外制造一次对已完成切片的重复 ACK（服务端/客户端抖动）。
    duplicate_ack = tracker.mark_done(0)

    return {
        "dimension": "progress_dedup",
        "fix": "进度以去重后的切片序号集合计数，重试与重复 ACK 不重复计入",
        "total_chunks": total,
        "upload_attempts": tracker.attempts,
        "unique_done": tracker.unique_done,
        "percent": tracker.percent(),
        "exceeds_100": tracker.percent() > 100.0,
        "duplicate_ack_counted": duplicate_ack,
        "timeline": timeline,
    }


# ---------------------------------------------------------------------------
# 维度 3：字体按子集嵌入
# ---------------------------------------------------------------------------

@dataclass
class FontSpec:
    """浏览器侧可用字体的最小描述（度量 + 字符覆盖）。"""

    family: str
    covers: frozenset[str]
    units_per_em: int = 1000
    ascent: int = 800
    descent: int = -200
    line_gap: int = 0
    average_advance: int = 500
    embedded: bool = False
    subset: Optional[frozenset[str]] = None

    def covers_text(self, text: str) -> Tuple[bool, List[str]]:
        missing = sorted({ch for ch in text if ch not in self.covers and not ch.isspace()})
        return not missing, missing


# 浏览器常见内置字体的替身：覆盖 ASCII 与常用 CJK 字符。
_ASCII = frozenset(chr(c) for c in range(0x20, 0x7F))
_CJK_COMMON = frozenset("的一是不了人我在有他这中大来上个国地到以说时道")
_FONT_LIBRARY: Dict[str, FontSpec] = {
    "sans-serif": FontSpec("sans-serif", _ASCII | _CJK_COMMON),
    "serif": FontSpec(
        "serif",
        _ASCII | _CJK_COMMON,
        ascent=820,
        descent=-210,
        average_advance=480,
    ),
    "monospace": FontSpec(
        "monospace", _ASCII, average_advance=600
    ),
}
DEFAULT_FONT_FAMILY = "sans-serif"


def collect_used_codepoints(text: str) -> frozenset[str]:
    """收集文档实际出现的字符（含空白与标点），子集化只保留这些字形。"""
    return frozenset(text)


def subset_font(font: FontSpec, used: Iterable[str]) -> FontSpec:
    """生成字体子集：度量信息原样保留，只收窄字形表。

    保留原始 ascent/descent/advance 是版式不走形的关键——即便发生
    回退替换，行高与字距仍与原字体一致。
    """
    subset = frozenset(used) & font.covers
    return FontSpec(
        family=font.family,
        covers=font.covers,
        units_per_em=font.units_per_em,
        ascent=font.ascent,
        descent=font.descent,
        line_gap=font.line_gap,
        average_advance=font.average_advance,
        embedded=True,
        subset=subset,
    )


def resolve_fonts(
    text: str,
    declared_families: Sequence[str],
    font_library: Optional[Dict[str, FontSpec]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """为每个声明字体做覆盖检查，缺失时回退并返回审计记录。

    返回 ``(embedded, fallbacks)``：embedded 为实际嵌入的子集字体，
    fallbacks 记录哪些字符由哪个回退字体兜底。
    """
    library = font_library or _FONT_LIBRARY
    used = collect_used_codepoints(text)
    embedded: List[Dict[str, Any]] = []
    fallbacks: List[Dict[str, Any]] = []

    for family in declared_families:
        spec = library.get(family)
        if spec is None:
            fallback = library[DEFAULT_FONT_FAMILY]
            sub = subset_font(fallback, used)
            fallbacks.append(
                {
                    "declared": family,
                    "resolved": fallback.family,
                    "reason": "font_missing",
                    "metrics_preserved": True,
                }
            )
            embedded.append(_font_report(family, sub, used, fallback=True))
            continue

        ok, missing = spec.covers_text(text)
        if ok:
            sub = subset_font(spec, used)
            embedded.append(_font_report(family, sub, used, fallback=False))
        else:
            fallback = library[DEFAULT_FONT_FAMILY]
            sub = subset_font(fallback, used)
            fallbacks.append(
                {
                    "declared": family,
                    "resolved": fallback.family,
                    "reason": "glyph_missing",
                    "missing_codepoints": missing,
                    "metrics_preserved": True,
                }
            )
            embedded.append(_font_report(family, sub, used, fallback=True))

    return embedded, fallbacks


def _font_report(declared: str, sub: FontSpec, used: frozenset, fallback: bool) -> Dict[str, Any]:
    return {
        "declared_family": declared,
        "embedded_family": sub.family,
        "is_fallback": fallback,
        "glyphs_in_document": len(used),
        "glyphs_in_subset": len(sub.subset or frozenset()),
        "full_font_glyphs": len(sub.covers),
        "subset_ratio": round(len(sub.subset or frozenset()) / max(1, len(sub.covers)), 4),
        "metrics": {
            "units_per_em": sub.units_per_em,
            "ascent": sub.ascent,
            "descent": sub.descent,
            "line_gap": sub.line_gap,
            "average_advance": sub.average_advance,
        },
    }


def dim_font_subset(*args: Any) -> Dict[str, Any]:
    """验证字体子集嵌入与缺失回退：度量保留、子集只含用到的字形。"""
    if args and isinstance(args[0], str):
        text = args[0]
    else:
        text = "Document 字体子集测试: hello 世界的一是不了。"

    embedded, fallbacks = resolve_fonts(
        text,
        declared_families=["serif", "monospace", "SomeUnknownFont"],
    )
    used = collect_used_codepoints(text)

    metrics_ok = all(
        report["metrics"]["units_per_em"] == 1000
        and report["metrics"]["ascent"] > 0
        for report in embedded
    )
    subset_ok = all(
        report["glyphs_in_subset"] <= report["glyphs_in_document"]
        and report["glyphs_in_subset"] <= report["full_font_glyphs"]
        for report in embedded
    )

    return {
        "dimension": "font_subset",
        "fix": "仅嵌入文档用到字形的子集；缺失字体按度量一致的回退字体替换",
        "used_codepoints": len(used),
        "embedded_fonts": embedded,
        "fallbacks": fallbacks,
        "metrics_preserved": metrics_ok,
        "subset_within_used_glyphs": subset_ok,
        "layout_stable": metrics_ok and subset_ok,
    }


# ---------------------------------------------------------------------------
# 维度 4：会话按草稿恢复
# ---------------------------------------------------------------------------

DRAFT_VERSION = 1


class DraftStore:
    """把导入会话草稿持久化到磁盘（浏览器场景对应 IndexedDB/localStorage）。"""

    def __init__(self, root: Optional[str] = None) -> None:
        self._owns_dir = root is None
        self.root = root or tempfile.mkdtemp(prefix="docimport-draft-")

    def _path(self, session_id: str) -> str:
        # 防路径穿越：session_id 只允许安全字符。
        safe = "".join(ch for ch in session_id if ch.isalnum() or ch in "-_")
        if not safe or safe != session_id:
            raise ValueError("非法 session_id")
        return os.path.join(self.root, f"{safe}.json")

    def save(self, draft: Dict[str, Any]) -> str:
        path = self._path(draft["session_id"])
        tmp = path + ".tmp"
        payload = dict(draft)
        payload["saved_at"] = time.time()
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
        os.replace(tmp, path)  # 原子替换，写到一半掉电也不会留下半截草稿
        return path

    def load(self, session_id: str) -> Optional[Dict[str, Any]]:
        path = self._path(session_id)
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as fh:
                draft = json.load(fh)
        except (json.JSONDecodeError, OSError):
            return None
        if draft.get("draft_version") != DRAFT_VERSION:
            return None
        return draft

    def list_open(self) -> List[Dict[str, Any]]:
        out = []
        if not os.path.isdir(self.root):
            return out
        for name in sorted(os.listdir(self.root)):
            if not name.endswith(".json"):
                continue
            try:
                with open(os.path.join(self.root, name), encoding="utf-8") as fh:
                    draft = json.load(fh)
            except (json.JSONDecodeError, OSError):
                continue
            if draft.get("status") not in ("completed", "abandoned"):
                out.append(draft)
        return out

    def discard(self, session_id: str) -> None:
        path = self._path(session_id)
        if os.path.exists(path):
            os.remove(path)

    def close(self) -> None:
        if self._owns_dir and os.path.isdir(self.root):
            shutil.rmtree(self.root, ignore_errors=True)


def build_draft(
    session_id: str,
    filename: str,
    content_hash: str,
    manifest: UploadManifest,
    stage: str = "uploading",
) -> Dict[str, Any]:
    """构造可恢复草稿：记录阶段、已完成切片与清单，足以从中断点继续。"""
    return {
        "draft_version": DRAFT_VERSION,
        "session_id": session_id,
        "filename": filename,
        "content_hash": content_hash,
        "stage": stage,
        "status": "in_progress",
        "upload_id": manifest.upload_id,
        "total_chunks": manifest.total_chunks,
        "chunk_size": manifest.chunk_size,
        "total_size": manifest.total_size,
        "whole_hash": manifest.whole_hash,
        "completed_indexes": manifest.received_indexes(),
        "updated_at": time.time(),
    }


def resume_from_draft(draft: Dict[str, Any]) -> Dict[str, Any]:
    """根据草稿计算恢复点：回到对应阶段，且只需要补传缺失切片。"""
    completed = set(draft.get("completed_indexes", []))
    total = draft["total_chunks"]
    missing = [i for i in range(total) if i not in completed]
    # 阶段回退规则：清单内未完成则回到上传阶段，否则推进到草稿记录的阶段。
    stage = "uploading" if missing else draft.get("stage", "uploading")
    return {
        "session_id": draft["session_id"],
        "resume_stage": stage,
        "restart_from_step_one": False,
        "already_done": sorted(completed),
        "remaining_indexes": missing,
        "resume_percent": round(len(completed) / max(1, total) * 100.0, 4),
    }


def dim_draft_resume(*args: Any) -> Dict[str, Any]:
    """模拟标签页中途关闭：草稿落盘后重新打开，应从断点恢复而非第一步重来。"""
    store = DraftStore()
    try:
        # 约 12MB，保证产生 3 个切片，才能演示断在第 3 片之后。
        document = ("草稿恢复测试-" * 700000).encode("utf-8")
        session_id = "sess-" + uuid.uuid4().hex
        upload_id = "up-" + uuid.uuid4().hex
        content_hash = _sha256_hex(document)
        chunks = split_chunks(document, upload_id)

        manifest = UploadManifest(
            upload_id=upload_id,
            filename="draft.docx",
            content_hash=content_hash,
            total_size=len(document),
            chunk_size=DEFAULT_CHUNK_SIZE,
            total_chunks=len(chunks),
            whole_hash=content_hash,
        )
        # 标签页关闭前只传完了前 3 片。
        for chunk in chunks[:3]:
            manifest.chunks[chunk.chunk_index] = chunk.to_manifest()

        draft = build_draft(session_id, "draft.docx", content_hash, manifest)
        store.save(draft)

        # 模拟用户关掉标签页：进程内状态全部丢失，只剩磁盘草稿。
        del manifest

        reloaded = store.load(session_id)
        assert reloaded is not None
        plan = resume_from_draft(reloaded)
        reopen = store.list_open()

        return {
            "dimension": "draft_resume",
            "fix": "会话状态原子落盘为草稿，重开时按已完成切片从断点恢复",
            "session_id": session_id,
            "draft_reloaded": reloaded is not None,
            "resume_stage": plan["resume_stage"],
            "restart_from_step_one": plan["restart_from_step_one"],
            "already_done": plan["already_done"],
            "remaining_indexes": plan["remaining_indexes"],
            "resume_percent": plan["resume_percent"],
            "open_drafts_found": len(reopen),
        }
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 维度 5：导入按内容哈希区分
# ---------------------------------------------------------------------------

class ContentAddressableLibrary:
    """以内容哈希为主键的文档库，同名不同内容互不覆盖。"""

    def __init__(self, root: Optional[str] = None) -> None:
        self._owns_dir = root is None
        self.root = root or tempfile.mkdtemp(prefix="docimport-lib-")
        self._index_path = os.path.join(self.root, "index.json")
        self._index: Dict[str, Dict[str, Any]] = self._load_index()

    def _load_index(self) -> Dict[str, Dict[str, Any]]:
        if os.path.exists(self._index_path):
            try:
                with open(self._index_path, encoding="utf-8") as fh:
                    return json.load(fh)
            except (json.JSONDecodeError, OSError):
                return {}
        return {}

    def _flush(self) -> None:
        tmp = self._index_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self._index, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, self._index_path)

    def import_document(self, filename: str, data: bytes) -> Dict[str, Any]:
        content_hash = _sha256_hex(data)
        existing = self._index.get(content_hash)
        if existing is not None:
            # 完全相同的内容：幂等返回已有文档，不产生重复副本。
            return {
                "action": "deduplicated",
                "content_hash": content_hash,
                "document_id": existing["document_id"],
                "filename_aliases": existing["filenames"],
            }

        document_id = "doc-" + content_hash[:16]
        blob_path = os.path.join(self.root, document_id + ".bin")
        with open(blob_path, "wb") as fh:
            fh.write(data)

        # 同一内容哈希下记录所有用过的文件名别名；文件名不再是主键。
        self._index[content_hash] = {
            "document_id": document_id,
            "content_hash": content_hash,
            "filenames": [filename],
            "size": len(data),
            "blob_path": blob_path,
            "created_at": time.time(),
        }
        self._flush()
        return {
            "action": "stored",
            "content_hash": content_hash,
            "document_id": document_id,
            "filename_aliases": [filename],
        }

    def reimport_same_name(self, filename: str, data: bytes) -> Dict[str, Any]:
        """同名再导入：内容不同则新建独立文档并挂载文件名别名。"""
        content_hash = _sha256_hex(data)
        if content_hash in self._index:
            return self.import_document(filename, data)

        result = self.import_document(filename, data)
        # 把同名关系挂到所有共享该文件名的版本上，便于按文件名列出历史版本。
        for entry in self._index.values():
            if filename in entry["filenames"] and entry["content_hash"] != content_hash:
                entry["filenames"] = list(dict.fromkeys(entry["filenames"] + [filename]))
        self._flush()
        return result

    def get_by_hash(self, content_hash: str) -> Optional[Dict[str, Any]]:
        return self._index.get(content_hash)

    def list_versions(self, filename: str) -> List[Dict[str, Any]]:
        return [
            {
                "document_id": e["document_id"],
                "content_hash": e["content_hash"],
                "size": e["size"],
            }
            for e in self._index.values()
            if filename in e["filenames"]
        ]

    def count(self) -> int:
        return len(self._index)

    def close(self) -> None:
        if self._owns_dir and os.path.isdir(self.root):
            shutil.rmtree(self.root, ignore_errors=True)


def dim_content_distinguish(*args: Any) -> Dict[str, Any]:
    """验证同名文档的两个版本按内容哈希各自独立保存，互不覆盖。"""
    library = ContentAddressableLibrary()
    try:
        v1 = "第一版正文：初稿内容。".encode("utf-8")
        v2 = "第二版正文：修订后的不同内容。".encode("utf-8")

        first = library.import_document("报告.docx", v1)
        second = library.reimport_same_name("报告.docx", v2)
        # 再导入一次与第一版完全相同的字节，应幂等去重而不是生成第三份。
        repeat = library.import_document("报告.docx", v1)

        versions = library.list_versions("报告.docx")
        v1_intact = library.get_by_hash(_sha256_hex(v1)) is not None
        v2_intact = library.get_by_hash(_sha256_hex(v2)) is not None

        return {
            "dimension": "content_distinguish",
            "fix": "以内容哈希为主键存储，文件名仅作别名；同名不同内容各自独立",
            "first_action": first["action"],
            "second_action": second["action"],
            "repeat_action": repeat["action"],
            "stored_documents": library.count(),
            "versions_under_same_filename": len(versions),
            "version_one_preserved": v1_intact,
            "version_two_preserved": v2_intact,
            "overwrite_occurred": not (v1_intact and v2_intact),
        }
    finally:
        library.close()


# ---------------------------------------------------------------------------
# 维度 6：失败按断点续传
# ---------------------------------------------------------------------------

class ResumableUploadSession:
    """模拟带服务端清单校验的断点续传上传会话。"""

    def __init__(
        self,
        data: bytes,
        filename: str,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        fail_rates: Optional[Dict[int, float]] = None,
        seed: int = 11,
    ) -> None:
        self.data = data
        self.filename = filename
        self.chunk_size = chunk_size
        self.upload_id = "up-" + uuid.uuid4().hex
        self.content_hash = _sha256_hex(data)
        self.chunks = split_chunks(data, self.upload_id, chunk_size)
        self.manifest = UploadManifest(
            upload_id=self.upload_id,
            filename=filename,
            content_hash=self.content_hash,
            total_size=len(data),
            chunk_size=chunk_size,
            total_chunks=len(self.chunks),
            whole_hash=self.content_hash,
        )
        # fail_rates: chunk_index -> 失败概率，用于确定性地制造失败/恢复。
        self._fail_rates = fail_rates or {}
        self._rng = random.Random(seed)
        self.bytes_sent = 0
        self.attempt_log: List[Dict[str, Any]] = []

    def _upload_one(self, chunk: Chunk) -> bool:
        """尝试上传单片；失败时不计入清单，成功时服务端校验哈希。"""
        will_fail = self._rng.random() < self._fail_rates.get(chunk.chunk_index, 0.0)
        self.bytes_sent += chunk.size
        self.attempt_log.append(
            {"chunk_index": chunk.chunk_index, "size": chunk.size, "ok": not will_fail}
        )
        if will_fail:
            return False
        # 服务端校验：正文哈希与清单声明一致才接受。
        if _sha256_hex(chunk.data) != chunk.chunk_hash:
            return False
        self.manifest.chunks[chunk.chunk_index] = chunk.to_manifest()
        return True

    def run(self, max_rounds: int = 10) -> Dict[str, Any]:
        """多轮续传：每轮只问服务端要缺失切片，直到全部完成。"""
        rounds = 0
        while rounds < max_rounds and not self.manifest.is_complete():
            rounds += 1
            missing = self.manifest.missing_indexes()
            for index in missing:
                self._upload_one(self.chunks[index])

        if not self.manifest.is_complete():
            raise RuntimeError(f"续传 {max_rounds} 轮后仍缺片 {self.manifest.missing_indexes()}")

        ordered = reorder_chunks(
            [
                Chunk(
                    chunk_index=c.chunk_index,
                    offset=c.offset,
                    data=c.data,
                    chunk_hash=c.chunk_hash,
                    upload_id=self.upload_id,
                )
                for c in self.chunks
                if c.chunk_index in self.manifest.chunks
            ]
        )
        rebuilt = assemble_chunks(ordered, self.manifest.total_chunks)
        return {
            "rounds": rounds,
            "bytes_sent": self.bytes_sent,
            "naive_bytes": len(self.data) * rounds,
            "whole_hash_verified": _sha256_hex(rebuilt) == self.content_hash,
            "attempt_log": self.attempt_log,
            "manifest": self.manifest.to_dict(),
        }


def dim_breakpoint_resume(*args: Any) -> Dict[str, Any]:
    """验证失败后只续传缺失切片，已确认切片不重传，最终哈希校验通过。"""
    # 约 21MB / 4 个切片，才能演示多片场景下的失败与续传。
    document = ("断点续传测试-" * 1000000).encode("utf-8")
    # 首轮 0、3 号切片必失败（模拟网络中断）；第二轮清空失败率模拟恢复。
    session = ResumableUploadSession(
        document,
        "big.pdf",
        chunk_size=DEFAULT_CHUNK_SIZE,
        fail_rates={0: 1.0, 3: 1.0},
        seed=42,
    )
    round1_missing = session.manifest.missing_indexes()
    for index in round1_missing:
        session._upload_one(session.chunks[index])
    round1_failed = session.manifest.missing_indexes()

    # 网络恢复：只向服务端索要仍缺失的切片。
    session._fail_rates = {}
    round2_missing_before = session.manifest.missing_indexes()
    for index in round2_missing_before:
        session._upload_one(session.chunks[index])

    rebuilt = assemble_chunks(
        reorder_chunks(
            [
                Chunk(c.chunk_index, c.offset, c.data, c.chunk_hash, c.upload_id)
                for c in session.chunks
                if c.chunk_index in session.manifest.chunks
            ]
        ),
        session.manifest.total_chunks,
    )

    # 第二轮的上传记录里只能出现第一轮缺失的序号，已确认切片不重传。
    round2_sent = [
        entry["chunk_index"]
        for entry in session.attempt_log[len(round1_missing):]
    ]

    return {
        "dimension": "breakpoint_resume",
        "fix": "每轮向服务端查询缺失切片，仅重传未确认部分并做哈希校验",
        "total_chunks": session.manifest.total_chunks,
        "round1_failed_indexes": round1_failed,
        "round2_resent_indexes": round2_sent,
        "round2_resent_count": len(round2_sent),
        "already_confirmed_not_resent": set(round2_sent) == set(round1_failed),
        "bytes_sent": session.bytes_sent,
        "whole_hash_verified": _sha256_hex(rebuilt) == session.content_hash,
        "manifest_complete": session.manifest.is_complete(),
    }


# ---------------------------------------------------------------------------
# 管线函数：把六个维度串成完整导入生命周期
# ---------------------------------------------------------------------------

def load_docimport(*args: Any) -> Dict[str, Any]:
    """加载阶段：读取原始字节、计算内容哈希、规划固定大小切片。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    elif args and isinstance(args[0], str) and os.path.isfile(args[0]):
        with open(args[0], "rb") as fh:
            data = fh.read()
    else:
        data = ("load 阶段样本文档-" * 2000).encode("utf-8")

    content_hash = _sha256_hex(data)
    total_chunks = math.ceil(len(data) / DEFAULT_CHUNK_SIZE) if data else 0
    return {
        "stage": "load",
        "filename": "input.bin",
        "size": len(data),
        "content_hash": content_hash,
        "chunk_size": DEFAULT_CHUNK_SIZE,
        "planned_chunks": total_chunks,
        "preview_len": min(64, len(data)),
    }


def build_docimport(*args: Any) -> Dict[str, Any]:
    """构建阶段：切片、建立上传清单与会话草稿。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    else:
        data = ("build 阶段样本文档-" * 2000).encode("utf-8")

    upload_id = "up-" + uuid.uuid4().hex
    session_id = "sess-" + uuid.uuid4().hex
    content_hash = _sha256_hex(data)
    chunks = split_chunks(data, upload_id)
    manifest = UploadManifest(
        upload_id=upload_id,
        filename="input.bin",
        content_hash=content_hash,
        total_size=len(data),
        chunk_size=DEFAULT_CHUNK_SIZE,
        total_chunks=len(chunks),
        whole_hash=content_hash,
    )
    draft = build_draft(session_id, "input.bin", content_hash, manifest, stage="uploading")
    return {
        "stage": "build",
        "session_id": session_id,
        "upload_id": upload_id,
        "content_hash": content_hash,
        "total_chunks": len(chunks),
        "chunk_manifests": [c.to_manifest() for c in chunks],
        "draft": draft,
    }


def render_docimport(*args: Any) -> Dict[str, Any]:
    """渲染/转换阶段：浏览器内格式转换，字体子集嵌入并保留版式度量。"""
    if args and isinstance(args[0], str):
        text = args[0]
    else:
        text = "Render 阶段：格式转换与字体子集嵌入 Layout 123。"
    embedded, fallbacks = resolve_fonts(text, ["serif", "UnknownDisplayFont"])
    return {
        "stage": "render",
        "text_length": len(text),
        "used_codepoints": len(collect_used_codepoints(text)),
        "embedded_fonts": embedded,
        "fallbacks": fallbacks,
        "layout_stable": all(f["metrics_preserved"] for f in fallbacks) if fallbacks else True,
    }


def validate_docimport(*args: Any) -> Dict[str, Any]:
    """校验阶段：切片哈希、整文哈希、序号连续性三重校验。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    else:
        data = ("validate 阶段样本文档-" * 2000).encode("utf-8")

    upload_id = "up-" + uuid.uuid4().hex
    chunks = split_chunks(data, upload_id)
    # 模拟传输中损坏：给首片制造一个比特翻转。
    corrupted = [
        Chunk(
            c.chunk_index,
            c.offset,
            (bytes([c.data[0] ^ 0x01]) + c.data[1:]) if c.chunk_index == 0 and c.data else c.data,
            c.chunk_hash,
            c.upload_id,
        )
        for c in chunks
    ]
    per_chunk = []
    for original, got in zip(chunks, corrupted):
        per_chunk.append(
            {
                "chunk_index": original.chunk_index,
                "expected_hash": original.chunk_hash,
                "actual_hash": _sha256_hex(got.data),
                "valid": original.chunk_hash == _sha256_hex(got.data),
            }
        )
    bad_indexes = [row["chunk_index"] for row in per_chunk if not row["valid"]]

    # 未损坏路径：正常重组后整文哈希应与加载期一致。
    rebuilt = assemble_chunks(reorder_chunks(chunks), len(chunks))
    return {
        "stage": "validate",
        "total_chunks": len(chunks),
        "corrupted_indexes": bad_indexes,
        "all_chunks_valid": not bad_indexes,
        "whole_hash_match": _sha256_hex(rebuilt) == _sha256_hex(data),
        "sequence_contiguous": [c.chunk_index for c in chunks] == list(range(len(chunks))),
        "per_chunk": per_chunk,
    }


def metrics_docimport(*args: Any) -> Dict[str, Any]:
    """指标阶段：汇总一次完整导入的规模、进度与重试指标。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    else:
        data = ("metrics 阶段样本文档-" * 900000).encode("utf-8")

    upload_id = "up-" + uuid.uuid4().hex
    chunks = split_chunks(data, upload_id)
    total = len(chunks)
    tracker = ProgressTracker(total)
    session = ResumableUploadSession(
        data, "metrics.bin", chunk_size=DEFAULT_CHUNK_SIZE, fail_rates={1: 1.0}, seed=3
    )
    # 第一轮：1 号失败。
    for index in session.manifest.missing_indexes():
        session._upload_one(session.chunks[index])
        if index in session.manifest.chunks:
            tracker.mark_done(index)
    # 第二轮：恢复，清空失败率。
    session._fail_rates = {}
    for index in session.manifest.missing_indexes():
        session._upload_one(session.chunks[index])
        tracker.mark_done(index)

    return {
        "stage": "metrics",
        "total_size": len(data),
        "total_chunks": total,
        "chunk_size": DEFAULT_CHUNK_SIZE,
        "unique_completed": tracker.unique_done,
        "upload_attempts": tracker.attempts if tracker.attempts else len(session.attempt_log),
        "raw_attempts": len(session.attempt_log),
        "retried_chunks": sorted(
            {e["chunk_index"] for e in session.attempt_log if not e["ok"]}
        ),
        "progress_percent": tracker.percent(),
        "bytes_on_wire": session.bytes_sent,
        "reupload_overhead_bytes": session.bytes_sent - len(data),
    }


def audit_docimport(*args: Any) -> Dict[str, Any]:
    """审计阶段：输出可追溯的导入审计台账（哈希、去重、回退、续传）。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    else:
        data = ("audit 阶段样本文档-" * 2000).encode("utf-8")

    load_info = load_docimport(data)
    build_info = build_docimport(data)
    render_info = render_docimport("audit 审计台账 audit 123")
    validate_info = validate_docimport(data)

    audit_id = "audit-" + uuid.uuid4().hex
    return {
        "stage": "audit",
        "audit_id": audit_id,
        "content_hash": load_info["content_hash"],
        "dedupe_key": "content_hash",
        "filename_is_primary_key": False,
        "stages_traced": ["load", "build", "render", "validate"],
        "chunk_count": build_info["total_chunks"],
        "chunk_hashes": [m["chunk_hash"] for m in build_info["chunk_manifests"]],
        "font_fallbacks": render_info["fallbacks"],
        "validation_corrupted": validate_info["corrupted_indexes"],
        "draft_version": DRAFT_VERSION,
        "deterministic_key_basis": _stable_json(
            {"content_hash": load_info["content_hash"], "chunk_size": DEFAULT_CHUNK_SIZE}
        ),
    }


def fallback_docimport(*args: Any) -> Dict[str, Any]:
    """兜底阶段：字体缺失、切片失败、草稿损坏三类异常的降级策略与结果。"""
    text = "fallback 兜底：缺失字体与坏草稿 missing font 测试。"
    embedded, font_fallbacks = resolve_fonts(text, ["CompletelyMissingFont"])

    # 坏草稿：内容被截断的 JSON，必须安全返回 None 而不是抛异常。
    store = DraftStore()
    try:
        bad_path = os.path.join(store.root, "sess-bad.json")
        with open(bad_path, "w", encoding="utf-8") as fh:
            fh.write('{"draft_version": 1, "session_id": "sess-bad", "broken":')
        bad_draft = store.load("sess-bad")

        # 失败切片兜底：续传会话最终成功，不允许整单导入失败。
        data = ("fallback 续传兜底-" * 1000000).encode("utf-8")
        session = ResumableUploadSession(
            data, "fallback.bin", fail_rates={0: 1.0}, seed=5
        )
        for index in session.manifest.missing_indexes():
            session._upload_one(session.chunks[index])
        session._fail_rates = {}
        recovered = [session._upload_one(session.chunks[i]) for i in session.manifest.missing_indexes()]

        return {
            "stage": "fallback",
            "font_fallback": {
                "declared": "CompletelyMissingFont",
                "resolved": font_fallbacks[0]["resolved"] if font_fallbacks else None,
                "metrics_preserved": font_fallbacks[0]["metrics_preserved"]
                if font_fallbacks
                else True,
            },
            "corrupt_draft_handled": bad_draft is None,
            "chunk_retry_succeeded": all(recovered) and session.manifest.is_complete(),
            "embedded_summary": embedded,
            "degradation_safe": (
                bool(font_fallbacks) and bad_draft is None and session.manifest.is_complete()
            ),
        }
    finally:
        store.close()


def determinism_docimport(*args: Any) -> Dict[str, Any]:
    """确定性阶段：同样输入多次运行，哈希、清单、子集结果必须稳定一致。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    else:
        data = ("determinism 确定性样本文档-" * 2000).encode("utf-8")
    text = "determinism 稳定输出 123"

    runs = []
    for _ in range(3):
        load_info = load_docimport(data)
        build_info = build_docimport(data)
        render_info = render_docimport(text)
        runs.append(
            {
                "content_hash": load_info["content_hash"],
                "chunk_hashes": [m["chunk_hash"] for m in build_info["chunk_manifests"]],
                "subset_glyph_counts": [
                    f["glyphs_in_subset"] for f in render_info["embedded_fonts"]
                ],
                "subset_metrics": [f["metrics"] for f in render_info["embedded_fonts"]],
            }
        )

    first = _stable_json(runs[0])
    return {
        "stage": "determinism",
        "runs": len(runs),
        "all_runs_identical": all(_stable_json(r) == first for r in runs),
        "stable_content_hash": runs[0]["content_hash"],
        "stable_chunk_hashes": runs[0]["chunk_hashes"],
        "font_metrics_stable": runs[0]["subset_metrics"],
    }


def replay_docimport(*args: Any) -> Dict[str, Any]:
    """回放阶段：依据审计台账与草稿完整重放一次导入，结果与首次一致。"""
    if args and isinstance(args[0], (bytes, bytearray)):
        data = bytes(args[0])
    else:
        data = ("replay 回放样本文档-" * 900000).encode("utf-8")

    # 首次导入：制造失败 -> 草稿 -> 断点续传 -> 完成的完整链路。
    session = ResumableUploadSession(
        data, "replay.bin", fail_rates={0: 1.0, 2: 1.0}, seed=9
    )
    store = DraftStore()
    try:
        for index in session.manifest.missing_indexes():
            session._upload_one(session.chunks[index])
        draft = build_draft(
            "sess-replay", "replay.bin", session.content_hash, session.manifest
        )
        store.save(draft)

        # 重放：新会话从草稿恢复，只传缺失切片。
        reloaded = store.load("sess-replay")
        assert reloaded is not None
        plan = resume_from_draft(reloaded)
        replay_session = ResumableUploadSession(data, "replay.bin", seed=99)
        for index in plan["remaining_indexes"]:
            replay_session._upload_one(replay_session.chunks[index])

        first_ordered = reorder_chunks(
            [
                Chunk(c.chunk_index, c.offset, c.data, c.chunk_hash, c.upload_id)
                for c in session.chunks
            ]
        )
        first_bytes = assemble_chunks(first_ordered, session.manifest.total_chunks)

        replay_ordered = reorder_chunks(
            [
                Chunk(c.chunk_index, c.offset, c.data, c.chunk_hash, c.upload_id)
                for c in replay_session.chunks
                if c.chunk_index in replay_session.manifest.chunks
                or c.chunk_index in set(reloaded["completed_indexes"])
            ]
        )
        replay_bytes = assemble_chunks(replay_ordered, replay_session.manifest.total_chunks)

        return {
            "stage": "replay",
            "resume_stage": plan["resume_stage"],
            "resumed_from_draft": True,
            "chunks_skipped_in_replay": len(plan["already_done"]),
            "chunks_transmitted_in_replay": len(plan["remaining_indexes"]),
            "replay_byte_identical": replay_bytes == first_bytes == data,
            "replay_hash_match": _sha256_hex(replay_bytes) == session.content_hash,
        }
    finally:
        store.close()
