import os

import click

from conda_oci_mirror import defaults
from conda_oci_mirror.logger import setup_logger
from conda_oci_mirror.mirror import Mirror


def warn_skipped(m):
    """Skipped invalid tags are upstream problems, so warn instead of failing."""
    if m.errors:
        click.echo(
            f"Warning: skipped {len(m.errors)} invalid package tags; see warnings above.",
            err=True,
        )


# The cache defaults to the present working directory
default_cache = os.path.join(os.getcwd(), "cache")


@click.group()
def main():
    pass


cache_dir_option = click.option(
    "--cache-dir", default=default_cache, help="Path to cache directory"
)
options = [
    click.option("-s", "--subdir", default=defaults.DEFAULT_SUBDIRS, multiple=True),
    click.option(
        "-p",
        "--package",
        help="Package name or glob pattern (repeatable)",
        default=[],
        multiple=True,
    ),
    click.option(
        "--registry", default=None, help="Registry URI (e.g., ghcr.io/username)"
    ),
    click.option("--dry-run/--no-dry-run", default=False, help="Dry run?"),
    click.option(
        "--workers",
        default=4,
        type=click.IntRange(min=1),
        help="How many workers to use in parallel",
    ),
    click.option(
        "--upload-delay",
        "--timeout",
        "timeout",
        default=500,
        type=click.IntRange(min=0),
        help="Upload delay in milliseconds (not an HTTP timeout)",
    ),
    cache_dir_option,
    click.option("-c", "--channel", help="Select channel", default="conda-forge"),
    click.option("--quiet", is_flag=True, help="Suppress informational logs"),
    click.option("--debug", is_flag=True, help="Enable debug logging"),
]


def add_options(options):
    """
    Function to return click options (all shared between commands)
    """

    def _add_options(func):
        for option in reversed(options):
            func = option(func)
        return func

    return _add_options


@main.command()
@add_options(options)
@click.option(
    "--shard-workers",
    default=2,
    type=click.IntRange(min=1),
    help="Parallel repodata shard uploads per subdir; kept low to spare the registry",
)
@click.option(
    "--repush-shards",
    is_flag=True,
    help="Push every repodata shard again, not only new ones (e.g. after a media type change)",
)
@click.option(
    "--full-scan",
    is_flag=True,
    help="List the tags of every package, not only those whose repodata shard "
    "changed since the published index",
)
def mirror(
    channel,
    subdir,
    registry,
    package,
    cache_dir,
    dry_run,
    quiet,
    debug,
    workers,
    timeout,
    shard_workers,
    repush_shards,
    full_scan,
):
    setup_logger(
        quiet=quiet,
        debug=debug,
    )
    m = Mirror(
        channel=channel,
        subdirs=subdir,
        packages=package,
        registry=registry,
        cache_dir=cache_dir,
        workers=workers,
        timeout=timeout,
        shard_workers=shard_workers,
        repush_shards=repush_shards,
        full_scan=full_scan,
    )
    m.update(dry_run)
    warn_skipped(m)


@main.command()
@add_options(options)
def pull_cache(
    channel,
    subdir,
    registry,
    package,
    cache_dir,
    dry_run,
    quiet,
    debug,
    workers,
    timeout,
):
    """
    Pull a remote host/user to a local cache_dir
    """
    setup_logger(
        quiet=quiet,
        debug=debug,
    )
    m = Mirror(
        channel=channel,
        subdirs=subdir,
        packages=package,
        registry=registry,
        cache_dir=cache_dir,
        workers=workers,
        timeout=timeout,
    )
    m.pull_latest(dry_run)
    warn_skipped(m)


@main.command()
@add_options(options)
@click.option(
    "--push-all", "--all", is_flag=True, help="Push all selected local packages"
)
def push_cache(
    channel,
    subdir,
    registry,
    package,
    cache_dir,
    dry_run,
    quiet,
    debug,
    push_all,
    workers,
    timeout,
):
    """
    Push a local cache in cache_dir to a remote host/user
    """
    setup_logger(
        quiet=quiet,
        debug=debug,
    )
    m = Mirror(
        channel=channel,
        subdirs=subdir,
        packages=package,
        registry=registry,
        cache_dir=cache_dir,
        workers=workers,
        timeout=timeout,
    )
    if push_all:
        m.push_all(dry_run)
    else:
        m.push_new(dry_run)
    warn_skipped(m)


@main.command()
# The migration reads the registry and upstream repodata, never the cache.
@add_options([option for option in options if option is not cache_dir_option])
@click.option(
    "--state-file",
    type=click.Path(dir_okay=False),
    help="File of migrated repositories: they are skipped, and new ones are appended",
)
@click.option(
    "--read-delay",
    default=25,
    type=click.IntRange(min=0),
    help="Milliseconds between manifest reads, across all workers",
)
def migrate_configs(
    read_delay,
    state_file,
    channel,
    subdir,
    registry,
    package,
    dry_run,
    quiet,
    debug,
    workers,
    timeout,
):
    """
    Rewrite published manifests to the OCI empty config descriptor.

    Manifests pushed before this descriptor was adopted carry a zero-byte config,
    which registries such as Amazon ECR cannot store, or an earlier `{}` config with
    another media type and no artifactType.
    """
    setup_logger(
        quiet=quiet,
        debug=debug,
    )
    m = Mirror(
        channel=channel,
        subdirs=subdir,
        packages=package,
        registry=registry,
        use_cache=False,
        workers=workers,
        timeout=timeout,
    )
    results = m.migrate_configs(
        dry_run, state_file=state_file, read_delay=read_delay / 1000.0
    )
    rewritten = sum(result["rewritten"] for result in results)
    tags = sum(result["tags"] for result in results)
    verb = "Would rewrite" if dry_run else "Rewrote"
    click.echo(f"{verb} {rewritten} of {tags} manifests in {len(results)} repositories")
    failed = [result for result in results if result["errors"]]
    for result in failed:
        for error in result["errors"]:
            click.echo(f"Failed {result['uri']}: {error}", err=True)
    if failed:
        raise SystemExit(f"{len(failed)} repositories had failures; rerun to retry.")
