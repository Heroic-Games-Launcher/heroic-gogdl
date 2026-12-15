import os
from types import SimpleNamespace

from gogdl.dl.objects import v2


def _depot_file(path, md5, top_level_md5=True):
    item = {'path': path, 'chunks': [{'md5': md5, 'compressedMd5': f'c_{md5}', 'size': 100, 'compressedSize': 50}]}
    if top_level_md5:
        item['md5'] = md5
    return v2.DepotFile(item, product_id='1441199941')


def _patch_diff(source, target, md5_source, md5_target, chunk_md5='patch_chunk'):
    return v2.FilePatchDiff({
        'path_source': source,
        'path_target': target,
        'md5_source': md5_source,
        'md5_target': md5_target,
        'md5': chunk_md5,
        'chunks': [{'md5': chunk_md5, 'compressedMd5': f'c_{chunk_md5}', 'size': 32, 'compressedSize': 16}],
    })


def _patch(*files):
    patch = v2.Patch()
    patch.files = list(files)
    return patch


def test_patches_match_distinct_paths_with_identical_source_md5():
    old = SimpleNamespace(files=[
        _depot_file('Items/def_gwint.xml', 'src_a', top_level_md5=False),
        _depot_file('Items_Plus/def_gwint.xml', 'src_a'),
    ])
    new = SimpleNamespace(files=[
        _depot_file('Items/def_gwint.xml', 'tgt_a1', top_level_md5=False),
        _depot_file('Items_Plus/def_gwint.xml', 'tgt_a2'),
    ])
    patch = _patch(
        _patch_diff('items\\def_gwint.xml', 'items\\def_gwint.xml', 'src_a', 'tgt_a1', 'patch_a1'),
        _patch_diff('items_plus\\def_gwint.xml', 'items_plus\\def_gwint.xml', 'src_a', 'tgt_a2', 'patch_a2'),
    )

    diff = v2.ManifestDiff.compare(new, old, patch)

    assert len(diff.changed) == 2
    assert all(isinstance(item, v2.FilePatchDiff) for item in diff.changed)
    by_target = {item.target: item for item in diff.changed}
    assert by_target[os.path.join('items', 'def_gwint.xml')].md5_target == 'tgt_a1'
    assert by_target[os.path.join('items_plus', 'def_gwint.xml')].md5_target == 'tgt_a2'
    assert by_target[os.path.join('items', 'def_gwint.xml')].new_file.path == os.path.join('Items', 'def_gwint.xml')
    assert (
        by_target[os.path.join('items_plus', 'def_gwint.xml')].new_file.path
        == os.path.join('Items_Plus', 'def_gwint.xml')
    )


def test_unchanged_file_is_not_patched_when_another_path_shares_source_md5():
    old = SimpleNamespace(files=[_depot_file('a/shared.xml', 'same_src'), _depot_file('b/shared.xml', 'same_src')])
    new = SimpleNamespace(files=[_depot_file('a/shared.xml', 'same_src'), _depot_file('b/shared.xml', 'new_b')])
    patch = _patch(_patch_diff('b\\shared.xml', 'b\\shared.xml', 'same_src', 'new_b'))

    diff = v2.ManifestDiff.compare(new, old, patch)

    assert len(diff.changed) == 1
    assert isinstance(diff.changed[0], v2.FilePatchDiff)
    assert diff.changed[0].target == os.path.join('b', 'shared.xml')


def test_patch_target_checksum_mismatch_falls_back_to_full_file():
    old = SimpleNamespace(files=[_depot_file('bin/app.dll', 'old_md5')])
    new = SimpleNamespace(files=[_depot_file('bin/app.dll', 'new_md5')])
    patch = _patch(_patch_diff('bin\\app.dll', 'bin\\app.dll', 'old_md5', 'wrong_new'))

    diff = v2.ManifestDiff.compare(new, old, patch)

    assert len(diff.changed) == 1
    assert isinstance(diff.changed[0], v2.DepotFile)
    assert diff.changed[0].path == os.path.join('bin', 'app.dll')
