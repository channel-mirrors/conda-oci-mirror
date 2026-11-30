# Packages and functions for them

import concurrent.futures
import copy
import datetime
import os
import queue
import tarfile
import tempfile
from urllib.parse import urljoin

import msgpack
import requests
import zstandard as zstd
from rattler import Version

from conda_oci_mirror import decorators, defaults, util
from conda_oci_mirror.logger import logger
from conda_oci_mirror.oras import Pusher, get_oras_client, registry_name
from conda_oci_mirror.package import (
    matches_package,
    package_reference,
    reverse_version_build_tag,
    skip_invalid_tag,
)

# Mapping of extensions to media types
package_extensions = {
    "conda": defaults.package_conda_media_type,
    "tar.bz2": defaults.package_tarbz2_media_type,
}


class RepoData:
    """
    Courtesy wrapper to repodata to get packages, save, etc.
    """

    def __init__(self, filename=None, package_types=None):
        self.filename = filename

        # Control access to package types
        # We don't expose this yet, but eventually could
        self.package_types = package_types or ["packages", "packages.conda"]
        self.data = {package_type: {} for package_type in self.package_types}

        # Loading data here (or with load) over-rides the dummy empty data above
        if filename is not None:
            self.load(filename)

    def load(self, filename):
        """
        Load a filename into the repository data.
        """
        self.filename = os.path.abspath(filename)
        self.data = util.read_json(filename)

    @property
    def packages(self):
        """
        Yield all package types, the filename and info
        """
        for key in self.package_types:
            yield from self.data.get(key, {}).items()

    @property
    def package_archives(self):
        """
        Return flat list of package archive file names
        """
        return [x[0] for x in list(self.packages)]

    def filtered_packages(self, names):
        """
        Yield a subset of packages in a set of names
        """
        # We can optionally accept a single string name
        if isinstance(names, str):
            names = [names]
        names = set(names)
        for package_file, info in self.packages:
            if info["name"] not in names:
                continue
            yield package_file, info

    def get_package_extension(self, pkg):
        """
        Get the package extension - sanity check it's conda or tar.bz2.
        """
        for ext in package_extensions:
            if pkg.endswith(ext):
                return ext
        raise ValueError(f"Unrecognized package extension for {pkg}")

    def get_package_mediatype(self, pkg):
        """
        Get the correct media type to ask for.
        """
        for ext, media_type in package_extensions.items():
            if pkg.endswith(ext):
                return media_type
        raise ValueError(f"Unrecognized package looking up media type {pkg}")

    @property
    def package_names(self):
        """
        Return unique set of package names
        """
        return {x[1]["name"] for x in self.packages}

    def latest_packages(self, names=None):
        """Select the newest version/build per name and archive format in one scan."""
        latest = {}
        versions = {}
        for filename, info in self.packages:
            if not matches_package(info["name"], names):
                continue
            version = info["version"]
            if version not in versions:
                versions[version] = Version(version)
            rank = (versions[version], info["build_number"])
            key = (info["name"], self.get_package_extension(filename))
            # Preserve the first record when version/build numbers tie, as before.
            if key not in latest or rank > latest[key][0]:
                latest[key] = (rank, filename, info)
        for _, filename, info in latest.values():
            yield filename, info

    def get_latest_tag(self, package, package_ext=None):
        """Return the newest conda version/build, optionally for one archive format."""
        candidates = (
            info
            for filename, info in self.latest_packages([package])
            if package_ext in (None, self.get_package_extension(filename))
        )
        latest = max(
            candidates,
            key=lambda info: (Version(info["version"]), info["build_number"]),
            default=None,
        )
        if latest is not None:
            return f"{latest['version']}-{latest['build']}"


@decorators.retry(attempts=5)
def push_manifest(pusher, uri):
    """
    Retry one metadata push; a dropped connection should not fail the run.

    Retrying per push, not the whole upload, avoids pushing shards again.
    """
    return pusher.push(uri)


def read_shard_index(content):
    return msgpack.unpackb(zstd.ZstdDecompressor().decompress(content), raw=False)


def shard_map(index):
    """Package name to its shard's hex digest."""
    return {
        name: digest if isinstance(digest, str) else bytes(digest).hex()
        for name, digest in index["shards"].items()
    }


def shard_digests(index):
    return set(shard_map(index).values())


class PackageRepo:
    """
    A package repository manages a conda package repository.

    Note that a PackageRepo can be used as the previous "SubdirAccessor"
    """

    def __init__(
        self,
        channel,
        subdir,
        cache_dir,
        registry=None,
        client=None,
        mirror_shards=True,
        shard_workers=2,
        repush_shards=False,
    ):
        self.channel = channel
        self.subdir = subdir
        self.cache_dir = cache_dir or defaults.CACHE_DIR
        self.timestamp = None
        self._existing_tags = {}
        self._existing_manifests = {}
        self.new_archives = set()
        self.errors = []
        self.mirror_shards = mirror_shards
        self.shard_workers = shard_workers
        self.repush_shards = repush_shards
        self.source_shards_url = None

        # Can be over-ridden by upload/tags/packages functions if desired
        self.client = client or get_oras_client(registry)
        self.registry = registry_name(registry)

    @property
    def repodata(self):
        return os.path.join(self.cache_dir, "repodata.json")

    @property
    def patches(self):
        """
        Repository metadata plus packages yanked.
        """
        return os.path.join(self.cache_dir, "repodata_from_packages.json")

    @property
    def shard_index(self):
        return os.path.join(self.cache_dir, "repodata_shards.msgpack.zst")

    @property
    def shards_dir(self):
        return os.path.join(self.cache_dir, "shards")

    @property
    def name(self):
        return os.path.join(self.channel, self.subdir)

    @decorators.require_registry
    def get_index_json(self, package):
        """
        Get the index.json for a particular package
        """
        container = (
            f"{self.registry}/{self.channel}/{self.subdir}/{package_reference(package)}"
        )

        # We pull to the higher up cache directory, which should extract to cache
        # E.g., '/tmp/pytest-of-vanessa/pytest-19/test_package_repo_linux_64_0/cache
        # and we extract '<ditto>/cache/zlib-1.2.11-0/info/index.json
        res = self.client.pull_by_media_type(
            container, self.cache_dir, defaults.info_index_media_type
        )
        if not res:
            raise ValueError(
                f"Cannot pull {container} {defaults.info_index_media_type}, does not exist."
            )
        return util.read_json(res[0])

    @decorators.require_registry
    def get_info(self, package):
        """
        Get the package info, returns an opened tarfile.

        We can change this to be something else (e.g., member retrieval) if desired.
        """
        container = (
            f"{self.registry}/{self.channel}/{self.subdir}/{package_reference(package)}"
        )
        res = self.client.pull_by_media_type(
            container, self.cache_dir, defaults.info_archive_media_type
        )
        if not res:
            raise ValueError(
                f"Cannot pull {container} {defaults.info_archive_media_type}, does not exist."
            )
        return tarfile.open(res[0], "r:gz")

    @decorators.require_registry
    def get_package(self, package):
        """
        Get the pull package .conda or .tar.bz2 file
        """
        container = (
            f"{self.registry}/{self.channel}/{self.subdir}/{package_reference(package)}"
        )

        # Try for latest .conda version first
        res = None
        for media_type in package_extensions.values():
            res = self.client.pull_by_media_type(container, self.cache_dir, media_type)
            if res:
                break

        # We cannot find either media type
        if not res:
            media_types = list(package_extensions.values())
            raise ValueError(
                f"Cannot pull {container} no media types {media_types} exist."
            )
        return res[0]

    def ensure_timestamp(self):
        """
        Ensure we have a timestamp when it was downloaded.
        """
        self.timestamp = datetime.datetime.now().astimezone()

    def ensure_repodata(self):
        """
        Ensure respository metadata is freshly downloaded.
        """
        self.timestamp = None
        util.mkdir_p(os.path.dirname(self.repodata))
        logger.info(f"Downloading patches for {self.channel}/{self.subdir}")

        # The repodata is "patched" by this file: repodata_from_packages.json
        patches = requests.get(
            f"https://conda.anaconda.org/{self.channel}/{self.subdir}/repodata_from_packages.json",
            allow_redirects=True,
            timeout=60,
        )
        logger.info(f"Downloading fresh repodata for {self.channel}/{self.subdir}")
        repodata = requests.get(
            f"https://conda.anaconda.org/{self.channel}/{self.subdir}/repodata.json",
            allow_redirects=True,
            timeout=60,
        )

        # Never publish stale metadata after a failed or invalid response.
        repodata.raise_for_status()
        repodata.json()
        if patches.status_code == 404:
            if os.path.exists(self.patches):
                os.remove(self.patches)
        else:
            patches.raise_for_status()
            patches.json()
            util.write_file(patches.text, self.patches)
        util.write_file(repodata.text, self.repodata)
        self.ensure_sharded_repodata()
        self.ensure_timestamp()

    def ensure_sharded_repodata(self):
        """
        Download the shard index and rewrite its base URLs for the OCI layout.

        Shards themselves are fetched in upload_shards, and only when they are
        not already referenced by the published index.
        """
        if not self.mirror_shards:
            return
        base_url = f"https://conda.anaconda.org/{self.channel}/{self.subdir}"
        response = requests.get(
            f"{base_url}/repodata_shards.msgpack.zst", allow_redirects=True, timeout=60
        )
        if response.status_code == 404:
            if os.path.exists(self.shard_index):
                os.remove(self.shard_index)
            return
        response.raise_for_status()

        index = read_shard_index(response.content)
        self.source_shards_url = urljoin(
            f"{base_url}/", index["info"].get("shards_base_url", "")
        )

        # OCI uses a single `repodata.json/shards` repository instead of mirroring the source
        # server's physical paths. Package and shard URLs must remain relative
        # to the OCI channel selected by rattler.
        index["info"]["base_url"] = ""
        index["info"]["shards_base_url"] = "./shards/"
        with open(self.shard_index, "wb") as index_file:
            index_file.write(
                zstd.ZstdCompressor().compress(msgpack.packb(index, use_bin_type=True))
            )

    def shards_repository(self, registry):
        """
        Repository holding the shards, one tag per shard digest.

        Nested under repodata.json so it can never collide with a package:
        conda package names cannot contain "/".
        """
        return f"{registry}/{self.channel}/{self.subdir}/repodata.json/shards"

    def get_published_shard_digests(self, registry, client):
        """
        Digests referenced by the published shard index.

        Shards are pushed before the index that references them, so these are
        known to exist and never need to be listed or pushed again.
        """
        index = self.get_published_shard_index(registry, client)
        return shard_digests(index) if index else set()

    def get_published_shard_index(self, registry, client):
        """The shard index of the published repodata.json:latest, or None."""
        uri = f"{registry}/{self.channel}/{self.subdir}/repodata.json:latest"
        manifest = client.get_optional_manifest(uri) or {}
        for layer in manifest.get("layers", []):
            if layer["mediaType"] not in (
                defaults.repodata_shards_media_type_v1,
                defaults.legacy_repodata_shards_media_type_v1,
            ):
                continue
            with tempfile.TemporaryDirectory() as tmp:
                path = client.download_blob(
                    uri, layer["digest"], os.path.join(tmp, "index")
                )
                with open(path, "rb") as index_file:
                    return read_shard_index(index_file.read())
        return None

    def changed_package_names(self, registry, client):
        """
        Names whose upstream shard differs from the published index, or None.

        The index is published only after every package upload of a run has
        succeeded, so a name with an unchanged shard has nothing new to mirror.
        None means there is nothing to compare against: no shards upstream, no
        published index, or one that cannot be read. Callers then scan everything.
        """
        if not self.mirror_shards or not os.path.exists(self.shard_index):
            return None
        try:
            published = self.get_published_shard_index(registry, client)
        except Exception as exc:  # noqa: BLE001 - a full scan still works
            logger.warning(f"Cannot read the published shard index: {exc}")
            return None
        if not published:
            return None
        with open(self.shard_index, "rb") as index_file:
            current = shard_map(read_shard_index(index_file.read()))
        before = shard_map(published)
        return {name for name, digest in current.items() if before.get(name) != digest}

    def download_shard(self, digest):
        shard_path = os.path.join(self.shards_dir, f"{digest}.msgpack.zst")
        if os.path.exists(shard_path) and util.sha256sum(shard_path) == digest:
            return shard_path
        util.mkdir_p(self.shards_dir)
        response = requests.get(
            urljoin(f"{self.source_shards_url.rstrip('/')}/", f"{digest}.msgpack.zst"),
            allow_redirects=True,
            timeout=60,
        )
        response.raise_for_status()
        with open(shard_path, "wb") as shard_file:
            shard_file.write(response.content)
        if util.sha256sum(shard_path) != digest:
            raise ValueError(f"Repodata shard {digest} has an unexpected digest")
        return shard_path

    def get_pushed_shard_digests(self, registry, client):
        """
        Shards already in the registry when no index references them yet.

        Only used until the first index is published, so a first push that was
        cut off (e.g. by a job time limit) resumes instead of starting over.
        One tag listing, never repeated once an index exists.
        """
        uri = self.shards_repository(registry)
        try:
            return set(client.get_tags(uri, N=100_000_000))
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 404:
                raise
            return set()

    def upload_shards(self, root, registry, client):
        """Push new immutable shards before publishing the index that references them."""
        if not self.mirror_shards or not os.path.exists(self.shard_index):
            return []

        with open(self.shard_index, "rb") as index_file:
            digests = shard_digests(read_shard_index(index_file.read()))
        if self.repush_shards:
            # Rewrite every shard manifest, e.g. after a shard media type change.
            existing = set()
        else:
            existing = self.get_published_shard_digests(registry, client)
            if not existing:
                existing = self.get_pushed_shard_digests(registry, client)
        new_digests = sorted(digests - existing)
        logger.info(f"  {len(new_digests)} of {len(digests)} repodata shards are new")
        if not new_digests:
            return []

        uri = self.shards_repository(registry)
        workers = min(self.shard_workers, len(new_digests))
        # Each thread gets its own client: token, headers and connection pool.
        clients = queue.SimpleQueue()
        for _ in range(workers):
            clients.put(copy.deepcopy(client))

        @decorators.retry(attempts=5)
        def push_shard(digest):
            shard_path = self.download_shard(digest)
            title = os.path.relpath(shard_path, root)
            worker_client = clients.get()
            try:
                worker_client.push_single_layer(
                    f"{uri}:{digest}",
                    shard_path,
                    defaults.repodata_shard_media_type_v1,
                    title,
                )
            finally:
                clients.put(worker_client)
            return {
                "uri": f"{uri}:{digest}",
                "layers": [
                    {
                        "path": shard_path,
                        "media_type": defaults.repodata_shard_media_type_v1,
                        "title": title,
                    }
                ],
            }

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            return list(pool.map(push_shard, new_digests))

    def upload(self, root, registry=None):
        """
        Publish the last loaded snapshot, downloading it if none has been loaded.
        """
        registry = registry or self.registry
        client = self.client if registry == self.registry else get_oras_client(registry)
        registry = registry_name(registry)
        if self.timestamp is None:
            self.ensure_repodata()
        pushes = self.upload_shards(root, registry, client)

        # title is used for archive name (path extracted to) so relative to root
        # note that we upload repodata.json here, not the one with yanked packages
        title = os.path.relpath(self.repodata, root)

        # Push should be relative to cache context
        uri = f"{registry}/{self.channel}/{self.subdir}/repodata.json"

        # Don't be pushy now, or actually, do :)
        pusher = Pusher(root, self.timestamp, client=client)
        pusher.add_layer(self.repodata, defaults.repodata_media_type_v1, title)

        # compress repodata with zstd
        compressed = self.compress_repodata()
        pusher.add_layer(
            compressed, defaults.repodata_media_type_v1_zst, title + ".zst"
        )

        if self.mirror_shards and os.path.exists(self.shard_index):
            pusher.add_layer(
                self.shard_index,
                defaults.repodata_shards_media_type_v1,
                os.path.relpath(self.shard_index, root),
            )

        # Push for a tag for the date, and latest
        for tag in pusher.created_at, "latest":
            logger.info(f"  pushing tag {tag}")
            pushes.append(push_manifest(pusher, f"{uri}:{tag}"))

        # Return pushes
        return pushes

    def compress_repodata(self):
        # Create a temporary file
        zst_file = self.repodata + ".zst"

        # Initialize Zstandard compressor
        cctx = zstd.ZstdCompressor(level=15)

        with open(self.repodata, "rb") as source_file:
            # Read the content of the source file
            data = source_file.read()

            # Compress the data
            compressed_data = cctx.compress(data)

            with open(zst_file, "wb") as fout:
                fout.write(compressed_data)

        # Return the path to the temporary file
        return zst_file

    def load_repodata(self, include_yanked=True):
        """
        Load repository data (json)

        We always retrieve it fresh.
        """
        self.ensure_repodata()
        if include_yanked and not os.path.exists(self.patches):
            logger.warning(
                "Repodata from packages (with yanked packages) does not exist, falling back to repodata.json"
            )
        elif include_yanked:
            return RepoData(self.patches)
        return RepoData(self.repodata)

    def find_packages(
        self, names=None, skips=None, registry=None, include_yanked=True, full_scan=True
    ):
        """
        Given loaded repository data, find packages of interest.

        With full_scan=False, only packages whose repodata shard changed since the
        published index have their tags listed; without an index to compare
        against, every package is scanned as with full_scan=True.
        """
        registry = registry or self.registry
        skips = skips or []
        self._existing_tags.clear()
        self._existing_manifests.clear()
        self.new_archives.clear()
        self.errors.clear()
        repodata = self.load_repodata(include_yanked)
        changed = None
        if not full_scan:
            client = (
                self.client if registry == self.registry else get_oras_client(registry)
            )
            changed = self.changed_package_names(registry, client)
            if changed is None:
                logger.info(f"{self.name}: no published shard index, scanning all")
            else:
                logger.info(f"{self.name}: {len(changed)} packages changed shards")

        # Most builds have one format; inspect layers when both formats are listed.
        for pkg, info in repodata.packages:
            # Case 1: we are given packages to filter to
            if not matches_package(info["name"], names):
                continue

            # Unchanged since the last publish: nothing new to mirror.
            if changed is not None and info["name"] not in changed:
                continue

            # Case 2: skip it entirely!
            if skips and info["name"] in skips:
                continue

            ext = repodata.get_package_extension(pkg)
            start = len(info["name"]) + 1
            end = -(len(ext) + 1)
            tag = pkg[start:end]
            if skip_invalid_tag(tag, f"{self.name}/{pkg}", self.errors):
                continue
            # ponytail: unique upstream formats use tag presence; full audits must
            # verify layers with get_existing_packages(verify_media_type=True).
            existing_packages = self.get_existing_packages(
                info["name"],
                registry=registry,
                package_ext=ext,
                verify_media_type=False,
            )
            exists = pkg in existing_packages
            if not exists:
                self.new_archives.add(pkg)
            other_key, other_ext = (
                ("packages", "tar.bz2")
                if ext == "conda"
                else ("packages.conda", "conda")
            )
            other_file = pkg[: -(len(ext) + 1)] + "." + other_ext
            if exists and other_file in repodata.data.get(other_key, {}):
                exists = self.has_package_format(info["name"], tag, ext, registry)
            if not exists:
                logger.info(f"Adding {pkg} to queue")
                yield pkg, info

    def get_existing_tags(self, package, registry=None):
        """
        Get existing tags for a package name
        """
        registry = registry or self.registry
        client = self.client if registry == self.registry else get_oras_client(registry)
        gh_name = f"{registry_name(registry)}/{self.channel}/{self.subdir}/{package_reference(package)}"
        key = (client.prefix, gh_name)
        if key not in self._existing_tags:
            try:
                tags = client.get_tags(gh_name, N=100_000_000)
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != 404:
                    raise
                tags = []
            logger.info(f"Found {len(tags)} tags for {gh_name}")
            self._existing_tags[key] = [reverse_version_build_tag(t) for t in tags]
        return self._existing_tags[key]

    def has_package_format(self, package, tag, package_ext, registry=None):
        """Inspect one tag's descriptors without downloading package blobs."""
        registry = registry or self.registry
        client = self.client if registry == self.registry else get_oras_client(registry)
        uri = f"{registry_name(registry)}/{self.channel}/{self.subdir}/{package_reference(package, tag)}"
        key = (client.prefix, uri)
        if key not in self._existing_manifests:
            self._existing_manifests[key] = client.get_optional_manifest(uri)
        manifest = self._existing_manifests[key] or {}
        return any(
            layer["mediaType"] == package_extensions[package_ext]
            for layer in manifest.get("layers", [])
        )

    def get_existing_packages(
        self, package, registry=None, package_ext="conda", verify_media_type=True
    ):
        """
        Get existing archives of one format, checking manifest layers by default.

        verify_media_type=False is a tag-only estimate used by the mirror's fast
        path. Full audits should keep the default; descriptors are cached per scan.
        """
        registry = registry or self.registry
        tags = self.get_existing_tags(package, registry=registry)
        if verify_media_type:
            tags = [
                tag
                for tag in tags
                if self.has_package_format(package, tag, package_ext, registry)
            ]
        return {f"{package}-{tag}.{package_ext}" for tag in tags}
