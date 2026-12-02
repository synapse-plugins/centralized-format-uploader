"""SMB 등 원격 스토리지 소스도 file_system 소스와 같은 결과를 낸다 (SYN-8196).

원격 스토리지의 경로 객체(``SMBPath`` 등 UPath)는 ``os.PathLike`` 가 아니다.
fsspec memory 파일시스템의 UPath 가 같은 성질을 가져 원격 소스를 대신한다.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from upath import UPath

from plugin.steps import (
    EnrichCocoMetadataStep,
    FinalizeCocoSplitStep,
    PreSplitCocoAnnotationsStep,
)

IMAGES = ['a.jpg', 'b.jpg']


class Context:
    use_single_path = True
    data_collection = object()

    def __init__(self, pathlib_cwd) -> None:
        self.pathlib_cwd = pathlib_cwd
        self.organized_files: list[dict] = []
        self.params: dict = {'extra_params': {'group_name': 'batch'}}

    def log(self, event: str, data: dict, file: str | None = None) -> None:
        pass


@pytest.fixture(params=['file_system', 'remote'])
def source_root(request, tmp_path: Path):
    root = tmp_path / 'source' if request.param == 'file_system' else UPath(f'memory:///syn-8196/{tmp_path.name}')
    for name in IMAGES:
        image = root / 'image_1' / name
        image.parent.mkdir(parents=True, exist_ok=True)
        image.write_bytes(b'jpeg')
    coco = {
        'images': [{'id': i, 'file_name': name, 'width': 8, 'height': 6} for i, name in enumerate(IMAGES, 1)],
        'annotations': [{'id': i, 'image_id': i, 'category_id': 1, 'bbox': [0, 0, 2, 2]} for i in (1, 2)],
        'categories': [{'id': 1, 'name': 'box'}],
    }
    (root / 'data_meta_1').mkdir(parents=True, exist_ok=True)
    (root / 'data_meta_1' / 'coco.json').write_text(json.dumps(coco))
    return root


def _organize_by_stem(root) -> list[dict]:
    groups = [
        {
            'files': {'image_1': root / 'image_1' / name, 'data_meta_1': root / 'data_meta_1' / f'{Path(name).stem}.json'},
            'meta': {},
        }
        for name in IMAGES
    ]
    return [*groups, {'files': {'data_meta_1': root / 'data_meta_1' / 'coco.json'}, 'meta': {}}]


def _data_meta_files(root) -> list[str]:
    return sorted(p.name for p in (root / 'data_meta_1').iterdir())


def test_split_enrich_finalize_leaves_source_as_it_was(source_root) -> None:
    context = Context(source_root)

    assert PreSplitCocoAnnotationsStep().execute(context).success
    assert _data_meta_files(source_root) == ['a.json', 'b.json', 'coco.json']
    context.organized_files = _organize_by_stem(source_root)
    enrich = EnrichCocoMetadataStep().execute(context)
    assert enrich.success, enrich.error
    assert [g['files']['image_1'].name for g in context.organized_files] == IMAGES
    assert [g['meta']['coco_annotation_count'] for g in context.organized_files] == [1, 1]
    assert [g['groups'] for g in context.organized_files] == [['batch'], ['batch']]
    assert FinalizeCocoSplitStep().execute(context).success

    assert _data_meta_files(source_root) == ['coco.json']


def test_rollback_removes_split_files(source_root) -> None:
    context = Context(source_root)
    step = PreSplitCocoAnnotationsStep()
    result = step.execute(context)
    assert result.success

    step.rollback(context, result)

    assert _data_meta_files(source_root) == ['coco.json']
