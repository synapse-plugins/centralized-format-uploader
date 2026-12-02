"""멀티 경로 모드에서도 중앙 COCO JSON 을 이미지별 JSON 으로 분할한다 (SYN-8329).

SDK 는 ``context.storage`` 에 자격증명을 숨긴 ``StorageSession`` 을 둔다 (SYN-7616).
테스트도 같은 핸들을 쓴다.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from synapse_sdk.utils.storage import StorageSession, get_pathlib

from plugin.steps import PreSplitCocoAnnotationsStep

IMAGES = ['a.jpg', 'b.jpg']


class Context:
    use_single_path = False
    data_collection = object()
    pathlib_cwd = None

    def __init__(self, storage, assets: dict) -> None:
        self.storage = storage
        self.params: dict = {'assets': assets}
        self.logs: list[tuple[str, dict]] = []

    def log(self, event: str, data: dict, file: str | None = None) -> None:
        self.logs.append((event, data))


def _write_source(root: Path, image_dir: str, meta_dir: str) -> None:
    for name in IMAGES:
        (root / image_dir).mkdir(parents=True, exist_ok=True)
        (root / image_dir / name).write_bytes(b'jpeg')
    coco = {
        'images': [{'id': i, 'file_name': name, 'width': 8, 'height': 6} for i, name in enumerate(IMAGES, 1)],
        'annotations': [{'id': i, 'image_id': i, 'category_id': 1, 'bbox': [0, 0, 2, 2]} for i in (1, 2)],
        'categories': [{'id': 1, 'name': 'box'}],
    }
    (root / meta_dir).mkdir(parents=True, exist_ok=True)
    (root / meta_dir / 'coco.json').write_text(json.dumps(coco))


@pytest.mark.parametrize(
    ('image_dir', 'meta_dir'),
    [('images', 'annotations'), ('dataset', 'dataset')],
    ids=['separate_dirs', 'shared_dir'],
)
def test_multi_path_splits_coco_next_to_where_organize_reads(tmp_path: Path, image_dir: str, meta_dir: str) -> None:
    _write_source(tmp_path, image_dir, meta_dir)
    storage = StorageSession(provider_name='file_system', configuration={'location': str(tmp_path)})
    context = Context(storage, {'image_1': {'path': image_dir}, 'data_meta_1': {'path': meta_dir}})

    result = PreSplitCocoAnnotationsStep().execute(context)

    assert result.success, result.error
    assert result.data['split'] is True, context.logs
    meta_path = get_pathlib(storage, context.params['assets']['data_meta_1']['path'])
    split = {p.name: json.loads(p.read_text()) for p in meta_path.glob('*.json') if p.name != 'coco.json'}
    assert sorted(split) == ['a.json', 'b.json']
    assert [len(split[f'{Path(n).stem}.json']['annotations']) for n in IMAGES] == [1, 1]


def test_multi_path_unresolvable_directory_logs_reason(tmp_path: Path) -> None:
    storage = StorageSession(provider_name='file_system', configuration={'location': str(tmp_path)})
    context = Context(storage, {'image_1': {'path': 'images'}, 'data_meta_1': {'path': 'missing'}})

    result = PreSplitCocoAnnotationsStep().execute(context)

    assert result.success
    assert result.data['split'] is False
    [(event, data)] = context.logs
    assert event == 'pre_split_skipped_no_directory'
    assert 'missing' in data['reason']
