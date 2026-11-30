import json
import shutil
from pathlib import Path
from unittest.mock import MagicMock, Mock

import msgpack
import pytest
import requests
import zstandard

from conda_oci_mirror import defaults, util
from conda_oci_mirror.mirror import Mirror
from conda_oci_mirror.oras import Pusher, Registry
from conda_oci_mirror.package import Package
from conda_oci_mirror.repo import PackageRepo, RepoData
from conda_oci_mirror.tasks import TaskBase


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("Unexpected network request")

    monkeypatch.setattr("requests.sessions.Session.request", no_network)
    monkeypatch.setattr(TaskBase, "wait", lambda *args: None)
    monkeypatch.setattr("conda_oci_mirror.tasks.time.sleep", lambda seconds: None)


@pytest.mark.parametrize("serial", [False, True])
@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
def test_metadata_waits_for_all_packages(monkeypatch, tmp_path, serial, fail, dry_run):
    mirror = Mirror(
        "test",
        [],
        subdirs=["linux-64", "osx-64"],
        registry="example.com/test",
        cache_dir=tmp_path,
    )
    monkeypatch.setattr(
        PackageRepo, "find_packages", lambda *args, **kwargs: [("demo-1.0-0.conda", {})]
    )
    monkeypatch.setattr(Package, "ensure_file", lambda self: None)
    monkeypatch.setattr(Package, "delete", lambda self: None)
    completed = set()
    published = []

    def upload_package(package, dry_run=False):
        if fail:
            raise RuntimeError("upload failed")
        completed.add(package.subdir)
        return [package.subdir]

    def upload_repo(repo, *args, **kwargs):
        assert completed == set(mirror.subdirs)
        published.append(repo.subdir)
        return ["repodata"]

    monkeypatch.setattr(Package, "upload", upload_package)
    monkeypatch.setattr(PackageRepo, "upload", upload_repo)
    # Reverse completion order: queue position must not imply a dependency.
    pool_factory = MagicMock()
    pool = pool_factory.return_value.__enter__.return_value
    pool.map.side_effect = lambda func, tasks: [func(t) for t in reversed(tasks)]
    monkeypatch.setattr("conda_oci_mirror.tasks.mp.Pool", pool_factory)

    if fail:
        with pytest.raises(RuntimeError, match="upload failed"):
            mirror.update(serial=serial, dry_run=dry_run)
        assert not published
    else:
        results = mirror.update(serial=serial, dry_run=dry_run)
        assert len(results) == (2 if dry_run else 4)
        assert set(published) == (set() if dry_run else set(mirror.subdirs))


def response(status=200, text='{"packages": {}}'):
    result = requests.Response()
    result.status_code = status
    result._content = text.encode()
    return result


@pytest.mark.parametrize("preload", [False, True])
def test_publish_one_snapshot_with_distinct_layer_filenames(
    tmp_path, monkeypatch, preload
):
    repo = PackageRepo("test", "noarch", tmp_path, "example.com/test")
    # The channel has no shard index, so no shard layer is published.
    get = Mock(side_effect=[response(), response(), response(404)])
    monkeypatch.setattr("conda_oci_mirror.repo.requests.get", get)
    monkeypatch.setattr(
        Pusher, "push", lambda self, uri: {"uri": uri, "layers": self.layers}
    )
    if preload:
        repo.load_repodata()
    pushed = repo.upload(tmp_path)
    assert get.call_count == 3
    assert all(call.kwargs["timeout"] == 60 for call in get.call_args_list)
    layers = pushed[0]["layers"]
    assert [layer["title"] for layer in layers] == [
        "repodata.json",
        "repodata.json.zst",
    ]

    # Pull both layers through the real filename-selection code.
    client = Registry()
    manifest = {
        "layers": [
            {
                "mediaType": layer["media_type"],
                "digest": "sha256:" + util.sha256sum(layer["path"]),
                "annotations": {"org.opencontainers.image.title": layer["title"]},
            }
            for layer in layers
        ]
    }
    monkeypatch.setattr(client, "get_manifest", Mock(return_value=manifest))
    sources = {
        layer["digest"]: source["path"]
        for layer, source in zip(manifest["layers"], layers)
    }
    monkeypatch.setattr(
        client,
        "download_blob",
        lambda container, digest, outfile: shutil.copyfile(sources[digest], outfile),
    )
    destination = tmp_path / "pulled"
    destination.mkdir()
    client.pull_by_media_type("example.com/test/repodata:latest", str(destination))
    raw = (destination / "repodata.json").read_bytes()
    compressed = (destination / "repodata.json.zst").read_bytes()
    assert json.loads(raw) == {"packages": {}}
    assert zstandard.ZstdDecompressor().decompress(compressed) == raw


@pytest.mark.parametrize("bad_response", [response(500), response(text="invalid json")])
@pytest.mark.parametrize("bad_patches", [False, True])
def test_invalid_metadata_is_not_published(
    tmp_path, monkeypatch, bad_response, bad_patches
):
    repo = PackageRepo("test", "noarch", tmp_path, "example.com/test")
    Path(repo.repodata).write_text('{"packages": {"old": {}}}')
    original = Path(repo.repodata).read_bytes()
    responses = (
        [bad_response, response()] if bad_patches else [response(), bad_response]
    )
    monkeypatch.setattr(
        "conda_oci_mirror.repo.requests.get", Mock(side_effect=responses)
    )
    push = Mock()
    monkeypatch.setattr(Pusher, "push", push)
    with pytest.raises((requests.HTTPError, ValueError)):
        repo.upload(tmp_path)
    push.assert_not_called()
    assert repo.timestamp is None
    assert Path(repo.repodata).read_bytes() == original


def test_missing_optional_metadata_does_not_reuse_stale_file(tmp_path, monkeypatch):
    repo = PackageRepo("test", "noarch", tmp_path, "example.com/test")
    Path(repo.patches).write_text('{"packages": {"old": {}}}')
    monkeypatch.setattr(
        "conda_oci_mirror.repo.requests.get",
        Mock(side_effect=[response(404), response(), response(404)]),
    )
    assert list(repo.load_repodata().packages) == []
    assert not Path(repo.patches).exists()


def test_tag_cache_is_scoped_and_decodes_consistently(tmp_path, monkeypatch):
    get = Mock(return_value=["1.0__p__local-0"])
    monkeypatch.setattr(Registry, "get_tags", get)
    for channel, subdir in [
        ("test", "noarch"),
        ("other", "noarch"),
        ("test", "linux-64"),
    ]:
        repo = PackageRepo(channel, subdir, tmp_path, "example.com/first")
        for registry in ["example.com/first", "example.com/second"]:
            assert repo.get_existing_tags("_demo", registry) == ["1.0+local-0"]
            assert repo.get_existing_tags("_demo", registry) == ["1.0+local-0"]
    assert get.call_count == 6
    assert len({call.args[0] for call in get.call_args_list}) == 6
    assert all(call.args[0].endswith("/zzz_demo") for call in get.call_args_list)


def test_new_scan_refreshes_tags(tmp_path, monkeypatch):
    repo = PackageRepo("test", "noarch", tmp_path, "example.com/test")
    data = RepoData()
    data.data["packages"]["demo-1.0-0.tar.bz2"] = {"name": "demo"}
    monkeypatch.setattr(repo, "load_repodata", lambda *args: data)
    get = Mock(side_effect=[[], ["1.0-0"]])
    monkeypatch.setattr(Registry, "get_tags", get)
    assert len(list(repo.find_packages())) == 1
    assert list(repo.find_packages()) == []
    assert get.call_count == 2


def test_manifest_is_refreshed_between_pulls(tmp_path, monkeypatch):
    client = Registry()
    get = Mock(
        side_effect=[
            {"layers": []},
            {
                "layers": [
                    {
                        "mediaType": defaults.repodata_media_type_v1,
                        "digest": "sha256:" + "0" * 64,
                        "annotations": {
                            "org.opencontainers.image.title": "repodata.json"
                        },
                    }
                ]
            },
        ]
    )
    download = Mock(return_value=str(tmp_path / "repodata.json"))
    monkeypatch.setattr(client, "get_manifest", get)
    monkeypatch.setattr(client, "download_blob", download)
    uri = "example.com/test/repodata:latest"
    assert client.pull_by_media_type(uri, str(tmp_path)) == []
    assert client.pull_by_media_type(uri, str(tmp_path)) == [
        str(tmp_path / "repodata.json")
    ]
    assert get.call_count == 2
    download.assert_called_once()


@pytest.mark.parametrize(
    "index, expected",
    [
        ({}, {"subdir": "osx-64"}),
        ({"subdir": "noarch"}, {"subdir": "noarch"}),
    ],
)
def test_prepare_metadata_fills_missing_subdir(tmp_path, monkeypatch, index, expected):
    archive = tmp_path / "gmp-5.1.2-6.tar.bz2"
    archive.write_bytes(b"archive")
    package = Package(
        "test",
        "osx-64",
        archive.name,
        tmp_path,
        "example.com/test",
        existing_file=str(archive),
    )

    def extract(file, dest, components):
        (Path(dest) / "info").mkdir(parents=True)
        (Path(dest) / "info" / "index.json").write_text(json.dumps(index))

    monkeypatch.setattr("conda_oci_mirror.package.api.extract", extract)
    stage = tmp_path / "stage"
    package.prepare_metadata(str(stage))
    staged = stage / package.package_name / "info" / "index.json"
    assert json.loads(staged.read_text()) == expected


def test_dropped_connection_retries_only_the_failed_metadata_push(
    tmp_path, monkeypatch
):
    repo = PackageRepo("test", "noarch", tmp_path, "example.com/test")
    monkeypatch.setattr(
        "conda_oci_mirror.repo.requests.get",
        Mock(side_effect=[response(), response(), response(404)]),
    )
    monkeypatch.setattr("conda_oci_mirror.decorators.time.sleep", lambda seconds: None)
    attempts = []

    def push(self, uri):
        attempts.append(uri)
        if len(attempts) == 1:
            raise requests.exceptions.SSLError("record layer failure")
        return {"uri": uri, "layers": self.layers}

    monkeypatch.setattr(Pusher, "push", push)
    pushed = repo.upload(tmp_path)
    dated, latest = (item["uri"] for item in pushed)
    assert latest.endswith("repodata.json:latest")
    assert attempts == [dated, dated, latest]


@pytest.mark.parametrize("published", [True, False])
def test_incremental_scan_lists_only_changed_shards(tmp_path, monkeypatch, published):
    repo = PackageRepo("test", "noarch", tmp_path, "example.com/test")
    data = RepoData()
    for name in ("same", "changed", "added"):
        data.data["packages"][f"{name}-1.0-0.tar.bz2"] = {"name": name}
    monkeypatch.setattr(repo, "load_repodata", lambda *args: data)

    def index(shards):
        packed = msgpack.packb({"info": {}, "shards": shards}, use_bin_type=True)
        return zstandard.ZstdCompressor().compress(packed)

    upstream = {"same": b"\x01", "changed": b"\x03", "added": b"\x04"}
    Path(repo.shard_index).write_bytes(index(upstream))
    before = {"same": b"\x01", "changed": b"\x02", "gone": b"\x05"}
    monkeypatch.setattr(
        repo,
        "get_published_shard_index",
        lambda *args: (
            msgpack.unpackb(zstandard.ZstdDecompressor().decompress(index(before)))
            if published
            else None
        ),
    )
    listed = Mock(return_value=[])
    monkeypatch.setattr(Registry, "get_tags", listed)

    found = [name for name, _ in repo.find_packages(full_scan=False)]
    expected = ["changed", "added"] if published else ["same", "changed", "added"]
    assert found == [f"{name}-1.0-0.tar.bz2" for name in expected]
    assert listed.call_count == len(expected)

    # Full mirror mode still lists every package.
    listed.reset_mock()
    assert len(list(repo.find_packages())) == 3
    assert listed.call_count == 3
