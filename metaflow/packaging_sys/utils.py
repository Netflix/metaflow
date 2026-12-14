import os
from contextlib import contextmanager
from typing import Callable, Generator, List, Optional, Tuple

from ..util import to_unicode, walk_without_cycles


def walk(
    root: str,
    exclude_hidden: bool = True,
    file_filter: Optional[Callable[[str], bool]] = None,
    exclude_tl_dirs: Optional[List[str]] = None,
) -> Generator[Tuple[str, str], None, None]:
    root = to_unicode(root)  # handle files/folder with non ascii chars
    # Arcnames are relative to dirname(root): with a trailing separator ("/a/b/")
    # that is root itself, without one ("/a/b") it keeps the last component.
    # os.path.join adds a separator only when one is missing, so this also
    # works when dirname(root) is "/" (flow in the filesystem root) or ""
    # (relative root without a separator).
    prefixlen = len(os.path.join(os.path.dirname(root), ""))
    for (
        path,
        _,
        files,
    ) in walk_without_cycles(root, exclude_tl_dirs):
        # Only check path components *under* root for hidden directories;
        # ancestor directories (above root) are not relevant.
        rel = path[len(root.rstrip(os.sep)) :]
        if exclude_hidden and "/." in rel:
            continue
        # path = path[2:] # strip the ./ prefix
        # if path and (path[0] == '.' or './' in path):
        #    continue
        for fname in files:
            if file_filter is None or file_filter(fname):
                p = os.path.join(path, fname)
                yield p, p[prefixlen:]


def suffix_filter(suffixes: List[str]) -> Callable[[str], bool]:
    """
    Returns a filter function that checks if a file ends with any of the given suffixes.
    """
    suffixes = [s.lower() for s in suffixes]

    def _filter(fname: str) -> bool:
        fname = fname.lower()
        return (
            suffixes is None
            or (fname[0] == "." and fname in suffixes)
            or (fname[0] != "." and any(fname.endswith(suffix) for suffix in suffixes))
        )

    return _filter


@contextmanager
def with_dir(new_dir):
    current_dir = os.getcwd()
    os.chdir(new_dir)
    yield new_dir
    os.chdir(current_dir)
