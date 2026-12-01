import pytest
import web.docimport as mod

CASES = [
    ("dim_chunk_reorder", (1,)),
    ("dim_progress_dedup", (1,)),
    ("dim_font_subset", (1,)),
    ("dim_draft_resume", (1,)),
    ("dim_content_distinguish", (1,)),
    ("dim_breakpoint_resume", (1,)),
    ("load_docimport", (1,)),
    ("build_docimport", (1,)),
    ("render_docimport", (1,)),
    ("validate_docimport", (1,)),
    ("metrics_docimport", (1,)),
    ("audit_docimport", (1,)),
    ("fallback_docimport", (1,)),
    ("determinism_docimport", (1,)),
    ("replay_docimport", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
