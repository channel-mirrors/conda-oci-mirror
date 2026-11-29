import multiprocessing as mp
import time

import requests

from conda_oci_mirror import decorators
from conda_oci_mirror.logger import logger
from conda_oci_mirror.oras import get_oras_client, registry_name
from conda_oci_mirror.package import package_reference, skip_invalid_tag

# Counters for lifetime of tasks
package_counter = mp.Value("i", 0)
counter_start = mp.Value("d", time.time())
last_upload_time = mp.Value("d", time.time())
# Registry reads of migrate-configs, paced separately from the uploads.
last_read_time = mp.Value("d", time.time())


class TaskBase:
    """
    Shared task base for all tasks
    """

    def wait(self, wait_time=0.7, clock=last_upload_time):
        """
        Wait the appropriate timeout for the last upload time, or for the last
        event of another shared clock.
        """
        with clock.get_lock():
            lt = clock.value
            now = time.time()
            # Slighly slower than the original 0.5 rate limit
            if now - lt < wait_time:
                # print(f"Rate limit sleep for {(lt + wait_time) - now}")
                time.sleep((lt + wait_time) - now)
            # The time after the sleep: the time before it would let the next
            # caller through early, up to twice the intended rate.
            clock.value = time.time()


class RepoUploadTask(TaskBase):
    """
    The RepoUploadTask wraps a repository to upload a cache-dir to a registry.
    """

    def __init__(self, repo, registry, cache_dir, dry_run=False):
        self.repo = repo
        self.registry = registry
        self.cache_dir = cache_dir
        self.dry_run = dry_run

    def run(self):
        """
        Run the repo task, uploading the data and taking a pause if needed.
        """
        # Wait based on the last upload time across tasks
        self.wait()

        # This has retry wrapper - we get back metadata about the package pushed
        return self.repo.upload(self.cache_dir, registry=self.registry)


class PackageUploadTask(TaskBase):
    """
    Upload a package, optionally cleaning up mirror-owned downloads.
    """

    def __init__(self, pkg, dry_run=False, wait_time=0.5, cleanup=False):
        self.dry_run = dry_run
        self.pkg = pkg
        self.wait_time = wait_time
        self.cleanup = cleanup
        self.following = []

    def run(self):
        results = self._run()
        for task in self.following:
            results += task._run()
        return results

    def _run(self):
        """
        Run the task. This means:

        1. Creating the package-specific cache directory.
        2. Downloading the current file.
        3. Upload the package (or emulating it)
        """
        self.pkg.ensure_file()

        # Wait based on the last upload time across tasks
        self.wait(self.wait_time)

        # This has retry wrapper - we get back metadata about the package pushed
        result = self.pkg.upload(self.dry_run)

        with package_counter.get_lock(), counter_start.get_lock():
            package_counter.value += 1
            if package_counter.value % 10 == 0:
                elapsed_min = (time.time() - counter_start.value) / 60.0
                print(
                    "Average no packages / min: ", package_counter.value / elapsed_min
                )

            if package_counter.value % 50 == 0:
                package_counter.value = 0
                counter_start.value = time.time()

        # Cache pushes borrow local archives; only mirror downloads are disposable.
        if self.cleanup:
            self.pkg.delete()
        return result


class DownloadTask(TaskBase):
    """
    A simple task to download a blob / media type
    """

    def __init__(self, uri, cache_dir, media_type, client=None):
        self.client = client or get_oras_client(uri)
        self.uri = registry_name(uri)
        self.cache_dir = cache_dir
        self.media_type = media_type

    def run(self):
        """
        Run the task to download the package
        """
        # Wait based on the last interaction time
        self.wait()

        paths = self.client.pull_by_media_type(
            self.uri, self.cache_dir, self.media_type
        )
        if not paths:
            raise ValueError(f"No {self.media_type} layer found for {self.uri}")
        return paths


def describe(error):
    """An error message that is never empty, whatever str(error) is."""
    return f"{type(error).__name__}: {error}"


class ConfigRewriteTask(TaskBase):
    """
    Bring every manifest of one repository to the empty descriptor push() writes.

    Other manifests are left alone, so a run can be repeated or resumed. Failures
    are returned in the result: a tag cannot block the tags after it, and a
    repository cannot discard the others' results.
    """

    max_consecutive_failures = 5

    def __init__(
        self,
        uri,
        client,
        wait_time=0.5,
        dry_run=False,
        state_file=None,
        read_wait_time=0,
    ):
        self.uri = uri
        self.client = client
        self.wait_time = wait_time
        self.read_wait_time = read_wait_time
        self.dry_run = dry_run
        self.state_file = state_file

    @decorators.retry(attempts=3, giveup=decorators.is_permanent)
    def get_tags(self):
        self.wait(self.read_wait_time, clock=last_read_time)
        try:
            return self.client.get_tags(self.uri, N=100_000_000)
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 404:
                raise
            return []

    @decorators.retry(attempts=3, giveup=decorators.is_permanent)
    def rewrite(self, tag):
        uri = f"{self.uri}:{tag}"
        # Reads and writes are paced separately: a tag that is already current
        # costs one read and no write, so without their own pace reads would burst.
        self.wait(self.read_wait_time, clock=last_read_time)
        if self.client.get_legacy_config_manifest(uri) is None:
            return False
        if self.dry_run:
            return True
        self.wait(self.wait_time)
        return self.client.rewrite_config(uri)

    def run(self):
        result = {"uri": self.uri, "tags": 0, "rewritten": 0, "errors": []}
        try:
            tags = self.get_tags()
        except Exception as exc:  # noqa: BLE001 - reported by the caller
            tags = []
            result["errors"].append(describe(exc))
        failures = 0
        for tag in tags:
            result["tags"] += 1
            # A tag that keeps failing must not hide the tags after it, on any rerun.
            try:
                result["rewritten"] += self.rewrite(tag)
                failures = 0
            except Exception as exc:  # noqa: BLE001 - reported by the caller
                result["errors"].append(f"{tag}: {describe(exc)}")
                failures += 1
                if failures == self.max_consecutive_failures:
                    # The registry, not the tags: do not retry through the whole repository.
                    result["errors"].append(f"stopped after {failures} failed tags")
                    break
        for error in result["errors"]:
            logger.error(f"{self.uri}: {error}")
        # Every tag now has the descriptor, and the mirror only pushes new ones, so
        # later runs can skip the repository. Recorded as each task ends, so a run
        # that is stopped keeps what it finished; one line is one appending write.
        migrated = not result["errors"] and not (self.dry_run and result["rewritten"])
        if self.state_file and migrated:
            with open(self.state_file, "a") as state:
                state.write(self.uri + "\n")
        verb = "would rewrite" if self.dry_run else "rewrote"
        logger.info(
            f"{self.uri}: {verb} {result['rewritten']} of {result['tags']} manifests"
        )
        return result


class TaskRunner:
    """
    A task runner knows how to time and run tasks!
    """

    def __init__(self, workers=1):
        self.workers = workers
        self.tasks = []
        self.errors = []
        self._uploads = {}

    def add_task(self, task):
        if isinstance(task, PackageUploadTask):
            pkg = task.pkg
            if skip_invalid_tag(
                pkg.tag, f"{pkg.channel}/{pkg.subdir}/{pkg.package}", self.errors
            ):
                return
            key = (
                pkg.client.prefix,
                pkg.registry,
                pkg.channel,
                pkg.subdir,
                package_reference(pkg.package_name_bare, pkg.tag),
            )
            # ponytail: serialize per tag within this run; independent publishers
            # need external per-tag locks to avoid concurrent manifest updates.
            if key in self._uploads:
                task.pkg.new_tag = False
                self._uploads[key].following.append(task)
                return
            self._uploads[key] = task
        self.tasks.append(task)

    def run_serial(self):
        """
        Run tasks in serial (this is intended for debugging mostly)
        """
        with counter_start.get_lock():
            counter_start.value = time.time()

        # Keep track of results
        items = []
        for task in self.tasks:
            start = time.time()
            result = task.run()
            if isinstance(result, list):
                items += result
            else:
                items.append(result)
            end = time.time()
            elapsed = end - start

            # This should at least take 20 seconds
            # Otherwise we sleep a bit
            if elapsed < 3:
                print("Sleeping for ", 3 - elapsed)
                time.sleep(3 - elapsed)

        return items

    def run(self):
        """
        Run the tasks!
        """
        with counter_start.get_lock():
            counter_start.value = time.time()

        # Keep track of results
        items = []
        with mp.Pool(processes=self.workers) as pool:
            for result in pool.map(run_task, self.tasks):
                # This is a smaller list of packages/repo metadata pushes
                if isinstance(result, list):
                    items += result
                else:
                    items.append(result)

        # Return all results from running the task
        return items


def run_task(t):
    """
    Anything with a run function can be provided as a task.
    """
    return t.run()
