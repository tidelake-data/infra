#!/usr/bin/env python3
"""Bash 명령이 비밀값을 화면에 꺼내는지 검사하는 Claude Code PreToolUse hook.

settings.json의 deny 규칙은 명령 앞부분만 비교하므로 옵션 위치를 바꾸거나
파이프·다른 읽기 명령을 쓰면 비켜 간다. 이 hook은 명령 문자열 전체를 보고
비밀값을 출력하는 형태를 막는다. 막으면 종료 코드 2와 사유를 stderr로 돌려준다.

명령문에 값 파일 이름이 없어도 `grep -r foo local`처럼 값 파일이 든 폴더를
재귀로 읽는 명령이 있다. 이런 명령은 대상 폴더를 실제로 훑어 값 파일이 있는지
이름만 확인하고(내용은 읽지 않는다), 명령이 그 파일을 빼지 않으면 막는다.

원본은 메인 레포에 있고 `scripts/harness.py sync`가 하위 레포에 복사한다.
판정 사례 테스트는 `tests/`에 있다.
"""

import fnmatch
import glob
import json
import os
import re
import shlex
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

# 명령을 `;`, `&&`, `||`, `|`, 줄바꿈 단위로 나눠 각 조각을 따로 본다.
SEGMENT_SPLIT = re.compile(r"\|\||&&|[;|\n]")

# `.env`, `.env.local` 같은 실제 값 파일. `process.env.X`처럼 앞에 글자가 붙은 것은
# 코드 속 식별자라 제외한다. `.env.example`과 `.env.<이름>.example`은 비밀값이 없는 예시다.
ENV_FILE = re.compile(r"(?<![A-Za-z0-9_])\.env(?:\.[A-Za-z0-9_-]+)*(?![A-Za-z0-9_-])")
ENV_EXAMPLE = re.compile(r"\.example$")
SECRET_FILE_NAME = re.compile(r"\.env(?:\.[A-Za-z0-9_-]+)*")

# 값 파일 이름이 나와도 그 파일을 열지 않는 자리다. compose가 직접 읽게 넘기는 --env-file,
# 검색·묶기에서 빼는 패턴(--exclude, rg `-g '!…'`, find `! -name`, git `:!` pathspec)이다.
NAME_SCAN_EXEMPT = re.compile(
    r"--(?:env-file|exclude(?:-dir)?|ignore(?:-file|-dir)?)(?:=|\s+)\S+"
    r"|(?:\s-g|--glob|--iglob)(?:=|\s+)['\"]?!\S*"
    r"|(?:\s!|\s-not)\s+-i?(?:name|path|wholename|regex)\s+\S+"
    r"|\s['\"]?:(?:!|\^|\(exclude\))\S*"
)
# find의 이름 조건은 파일을 고르기만 한다. 내용을 읽는 -exec는 재귀 읽기 판정이 따로 본다.
FIND_WORD = re.compile(r"(?:^|\s)find\s")
FIND_NAME_TEST = re.compile(r"\s-i?(?:name|path|wholename|regex)\s+\S+")
ZIP_WORD = re.compile(r"(?:^|\s)zip\s")
ZIP_EXCLUDE = re.compile(r"\s-x(?:\s+[^-\s]\S*)+")

KUBECTL = re.compile(r"(?:^|\s|/)(?:kubectl|kc)\s")
KUBECTL_SECRET = re.compile(r"\bsecrets?\b")
KUBECTL_EXEC = re.compile(r"\s(?:exec|attach|debug|cp)\s")

DOCKER_COMPOSE_CONFIG = re.compile(r"\bdocker[\s-]compose\b.*\sconfig\b")
# 이 옵션들은 서비스·이미지 이름만 출력하거나 값을 채우지 않는다.
COMPOSE_CONFIG_SAFE = re.compile(
    r"\s(?:--services|--volumes|--images|--profiles|--networks|-q|--quiet|--no-interpolate)\b"
)

DOCKER_INSPECT = re.compile(r"\bdocker\s+(?:container\s+|compose\s+)?inspect\b")
INSPECT_FORMAT = re.compile(r"\s(?:-f|--format)[\s=]")
# Env를 직접 꺼내거나 전체(`.`, `.Config`)를 출력하는 format은 값을 노출한다.
INSPECT_LEAKY_FORMAT = re.compile(r"Env|Config\b|\{\{\s*(?:json\s+)?\.\s*\}\}")

DOCKER_EXEC = re.compile(r"\bdocker\s+(?:compose\s+)?exec\b")
DUMPS_ENVIRONMENT = re.compile(r"(?:^|\s)(?:env|printenv)(?:\s|$)|/proc/\S*environ")

# 재귀 탐색 상한. 이 저장소 루트 전체(약 3만 항목)를 훑는 데 0.5초쯤 걸린다.
# 상한에 걸리면 값 파일이 없다고 확인하지 못한 것이므로 막는다(fail-closed). 값 파일을
# 빼는 옵션을 붙이면 탐색 없이 통과하므로 막힌 뒤 바로 우회할 수 있다.
SCAN_MAX_ENTRIES = 100_000
SCAN_MAX_SECONDS = 2.0
SCAN_MAX_DEPTH = 32
# 의존성·캐시 폴더는 크고 사용자 값 파일이 없어 훑지 않는다.
SCAN_SKIP_DIRS = frozenset(
    {
        ".git",
        "node_modules",
        ".venv",
        "venv",
        "__pycache__",
        ".gradle",
        ".terraform",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".tox",
        ".next",
        ".turbo",
    }
)
# 명령이 값 파일을 빼는지 미리 볼 때 쓰는 대표 이름. 모두 빠지면 탐색하지 않는다.
REPRESENTATIVE_NAMES = (
    ".env",
    ".env.local",
    ".env.dev",
    ".env.development",
    ".env.prod",
    ".env.production",
    ".env.staging",
    ".env.test",
    ".env.private",
)

# 인자로 받은 파일 내용을 출력하거나 다른 곳으로 넘길 수 있는 명령.
CONTENT_READERS = frozenset(
    {
        "cat", "head", "tail", "less", "more", "bat", "batcat", "nl", "strings", "xxd",
        "od", "hexdump", "tac", "rev", "sort", "uniq", "cut", "paste", "awk", "gawk",
        "sed", "base64", "grep", "egrep", "fgrep", "rgrep", "rg", "ag", "ack", "jq", "yq",
        "diff", "cmp", "column", "fold", "fmt", "pr", "expand", "view", "vi", "vim",
        "python", "python3", "perl", "ruby", "node", "sh", "bash", "zsh", "source", ".",
    }
)  # fmt: skip
SHELLS = frozenset({"bash", "sh", "zsh", "dash", "ksh"})
GREP_FAMILY = frozenset({"grep", "egrep", "fgrep", "rgrep"})
SHELL_KEYWORDS = frozenset(
    {"{", "}", "!", "then", "do", "else", "elif", "if", "while", "until", "time", "command",
     "builtin", "exec", "nohup", "noglob"}
)  # fmt: skip
ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
GLOB_CHARS = re.compile(r"[*?\[]")
HEREDOC = re.compile(r"<<-?\s*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\1")
SHELL_HEREDOC = re.compile(r"(?:^|\s)(?:bash|sh|zsh)(?:\s+-\S+)*\s*<<")

GREP_SHORT_ARG = frozenset("efmABCdD")
GREP_LONG_ARG = frozenset(
    {"regexp", "file", "max-count", "after-context", "before-context", "context",
     "directories", "devices", "include", "exclude", "exclude-dir", "exclude-from", "label",
     "binary-files", "group-separator"}
)  # fmt: skip
RG_SHORT_ARG = frozenset("ABCEMTdefgjmrt")
RG_LONG_ARG = frozenset(
    {"regexp", "file", "glob", "iglob", "type", "type-not", "type-add", "type-clear",
     "after-context", "before-context", "context", "max-count", "threads", "max-columns",
     "encoding", "replace", "max-depth", "max-filesize", "colors", "color",
     "context-separator", "field-match-separator", "field-context-separator",
     "path-separator", "pre", "pre-glob", "sort", "sortr", "ignore-file", "engine",
     "dfa-size-limit", "regex-size-limit", "hyperlink-format", "generate"}
)  # fmt: skip
AG_SHORT_ARG = frozenset("ABCGgmpW")
AG_LONG_ARG = frozenset(
    {"ignore", "ignore-dir", "file-search-regex", "context", "after", "before", "max-count",
     "path-to-ignore", "width", "depth", "pager"}
)  # fmt: skip
ACK_SHORT_ARG = frozenset("ABCmt")
ACK_LONG_ARG = frozenset({"ignore-file", "ignore-dir", "type", "match", "context", "max-count"})
GIT_GREP_SHORT_ARG = frozenset("efABCmO")
GIT_GREP_LONG_ARG = frozenset({"regexp", "file", "context", "max-count", "max-depth", "threads"})
FD_SHORT_ARG = frozenset("deEtcjS")
FD_LONG_ARG = frozenset(
    {"max-depth", "min-depth", "extension", "exclude", "type", "search-path",
     "base-directory", "size", "changed-within", "changed-before", "owner", "threads"}
)  # fmt: skip
TAR_SHORT_ARG = frozenset("fCTXbHKLNVgI")
TAR_LONG_ARG = frozenset(
    {"file", "directory", "files-from", "exclude-from", "exclude", "blocking-factor",
     "format", "use-compress-program", "transform", "owner", "group", "mode", "mtime",
     "newer", "label", "to-command", "exclude-tag"}
)  # fmt: skip
DIFF_SHORT_ARG = frozenset("xXCDFILSUW")
DIFF_LONG_ARG = frozenset(
    {"exclude", "exclude-from", "ignore-matching-lines", "label", "starting-file"}
)

SCAN_LIMIT = "limit"

Matcher = Callable[[str, str], bool]
Opts = list[tuple[str, str | None]]


@dataclass
class Scan:
    """재귀 읽기 명령 하나가 어떤 파일을 읽는지 나타낸다.

    reads는 (표시 경로, 파일 이름)을 받아 그 파일을 읽으면 True를 돌려준다.
    prune은 (폴더 이름, 표시 경로)를 받아 그 폴더를 건너뛰면 True를 돌려준다.
    """

    tool: str
    hint: str
    roots: list[str]
    reads: Matcher
    prune: Matcher | None = None
    base: Path | None = None
    max_depth: int | None = None


def is_secret_file(name: str) -> bool:
    """파일 이름이 실제 값 파일(`.env`, `.env.local` 등, 예시 제외)이면 True."""
    return SECRET_FILE_NAME.fullmatch(name) is not None and not ENV_EXAMPLE.search(name)


def secret_name_in(segment: str) -> str | None:
    """명령 조각에 값 파일 이름이 열리는 자리로 나오면 그 이름을 돌려준다."""
    scan = NAME_SCAN_EXEMPT.sub(" ", segment)
    if FIND_WORD.search(scan):
        scan = FIND_NAME_TEST.sub(" ", scan)
    if ZIP_WORD.search(scan):
        scan = ZIP_EXCLUDE.sub(" ", scan)
    for match in ENV_FILE.finditer(scan):
        if not ENV_EXAMPLE.search(match.group(0)):
            return match.group(0)
    return None


def env_name_reason(name: str) -> str:
    return (
        f"`{name}` 파일은 실제 비밀값이 들어 있어 열지 않는다. "
        ".env.example을 참고하거나 사용자에게 묻는다."
    )


def find_violation(command: str, cwd: str | None = None) -> str | None:
    """명령이 비밀값을 노출하면 사유를, 아니면 None을 돌려준다.

    Args:
        command: Bash 도구로 실행할 명령 전체.
        cwd: 명령을 실행할 폴더. 재귀 읽기 대상 경로를 이 폴더 기준으로 찾는다.
            없으면 hook 프로세스의 현재 폴더를 쓴다.
    """
    for raw in SEGMENT_SPLIT.split(command):
        segment = f" {raw.strip()} "

        name = secret_name_in(segment)
        if name is not None:
            return env_name_reason(name)

        if KUBECTL.search(segment):
            if KUBECTL_SECRET.search(segment):
                return (
                    "Kubernetes Secret은 kubectl로 조회하지 않는다. "
                    "키 이름이 필요하면 gitops 매니페스트의 참조를 본다."
                )
            if KUBECTL_EXEC.search(segment):
                return (
                    "kubectl exec·attach·debug·cp는 Pod 안의 환경변수와 마운트된 Secret을 "
                    "꺼낼 수 있어 쓰지 않는다. 사용자에게 실행을 요청한다."
                )

        if DOCKER_COMPOSE_CONFIG.search(segment) and not COMPOSE_CONFIG_SAFE.search(segment):
            return (
                "docker compose config는 .env 값을 채워 출력한다. "
                "--no-interpolate나 --services 같은 옵션을 쓴다."
            )

        if DOCKER_INSPECT.search(segment):
            format_given = INSPECT_FORMAT.search(segment)
            if not format_given or INSPECT_LEAKY_FORMAT.search(segment):
                return (
                    "docker inspect 전체 출력에는 컨테이너 환경변수가 들어 있다. "
                    "--format으로 필요한 필드(예: {{.State.Health.Status}})만 꺼낸다."
                )

        exec_match = DOCKER_EXEC.search(segment)
        if exec_match and DUMPS_ENVIRONMENT.search(segment[exec_match.end() :]):
            return "컨테이너 안에서 env·printenv로 환경변수를 출력하지 않는다."
    return find_recursive_read(command, Path(cwd) if cwd else Path.cwd())


# --- 재귀·다중 파일 읽기 판정 ---------------------------------------------------------


def find_recursive_read(command: str, cwd: Path, depth: int = 0) -> str | None:
    """값 파일을 재귀·glob·묶기로 읽게 되는 명령이면 사유를 돌려준다."""
    if depth > 3:
        return None
    body, shell_scripts = strip_heredocs(command.replace("\\\n", " "))
    producer: list[str] | None = None
    for op, text in split_segments(body):
        tokens = strip_wrappers(tokenize(text))
        if not tokens:
            producer = None
            continue
        # 따옴표로 이름을 쪼갠 경우(`"local/.e"nv`)는 셸이 합친 뒤의 단어로 다시 본다.
        name = secret_name_in(f" {' '.join(tokens)} ")
        if name is not None:
            return env_name_reason(name)
        command_name = Path(tokens[0]).name
        if command_name in ("cd", "pushd"):
            cwd = change_dir(cwd, tokens[1:])
        else:
            piped_from = producer if op in ("|", "|&") else None
            reason = check_command(command_name, tokens[1:], cwd, piped_from, depth)
            if reason is not None:
                return reason
        producer = tokens
    for script in shell_scripts:
        reason = find_recursive_read(script, cwd, depth + 1)
        if reason is not None:
            return reason
    return None


def strip_heredocs(command: str) -> tuple[str, list[str]]:
    """here-document 본문을 명령에서 뺀다. 셸에 넘기는 본문은 따로 돌려준다."""
    lines = command.split("\n")
    kept: list[str] = []
    shell_scripts: list[str] = []
    index = 0
    while index < len(lines):
        line = lines[index]
        kept.append(line)
        index += 1
        match = HEREDOC.search(line)
        if match is None:
            continue
        delimiter = match.group(2)
        body: list[str] = []
        while index < len(lines) and lines[index].strip() != delimiter:
            body.append(lines[index])
            index += 1
        index += 1
        if SHELL_HEREDOC.search(line):
            shell_scripts.append("\n".join(body))
    return "\n".join(kept), shell_scripts


def split_segments(command: str) -> list[tuple[str, str]]:
    """따옴표 밖의 제어 연산자로 명령을 나눠 (앞 연산자, 조각) 목록을 돌려준다."""
    segments: list[tuple[str, str]] = []
    buffer: list[str] = []
    operator = ""
    quote = ""
    index = 0
    length = len(command)
    while index < length:
        char = command[index]
        if quote == "'":
            buffer.append(char)
            quote = "" if char == "'" else quote
            index += 1
            continue
        if char == "\\" and index + 1 < length:
            buffer.append(command[index : index + 2])
            index += 2
            continue
        if quote == '"' or char in "'\"":
            buffer.append(char)
            if quote == '"' and char == '"':
                quote = ""
            elif not quote:
                quote = char
            index += 1
            continue
        separator = control_operator(command, index)
        if separator is None:
            buffer.append(char)
            index += 1
            continue
        segments.append((operator, "".join(buffer)))
        buffer = []
        operator = separator
        index += len(separator)
    segments.append((operator, "".join(buffer)))
    return [(op, text) for op, text in segments if text.strip()]


def control_operator(command: str, index: int) -> str | None:
    pair = command[index : index + 2]
    if pair in ("&&", "||", "|&", ";;"):
        return pair
    char = command[index]
    if char in ";|\n()`":
        return char
    if char == "&":
        before = command[index - 1] if index else ""
        after = command[index + 1 : index + 2]
        # 2>&1, &>file 같은 리다이렉션은 연산자가 아니다.
        if before not in "<>" and after != ">":
            return "&"
    return None


def tokenize(text: str) -> list[str]:
    try:
        return shlex.split(text, comments=True)
    except ValueError:
        return text.split()


def strip_wrappers(tokens: list[str]) -> list[str]:
    """`sudo`, `env A=1`, `timeout 5` 같은 앞부분을 걷어 실제 명령부터 돌려준다."""
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if token in SHELL_KEYWORDS or ASSIGNMENT.match(token):
            index += 1
            continue
        if token in ("sudo", "doas", "env", "nice", "ionice", "timeout", "stdbuf"):
            index = skip_wrapper_options(token, tokens, index + 1)
            continue
        break
    return tokens[index:]


def skip_wrapper_options(wrapper: str, tokens: list[str], index: int) -> int:
    with_value = {
        "sudo": {"-u", "-g", "-C", "-D", "-h", "-p", "-r", "-t", "-U"},
        "doas": {"-u", "-C"},
        "env": {"-u", "-C", "-S"},
        "nice": {"-n"},
        "ionice": {"-c", "-n"},
        "timeout": {"-s", "-k"},
        "stdbuf": set(),
    }[wrapper]
    while index < len(tokens) and (
        tokens[index].startswith("-") or (wrapper == "env" and ASSIGNMENT.match(tokens[index]))
    ):
        index += 2 if tokens[index] in with_value else 1
    if wrapper == "timeout":
        index += 1
    return index


def change_dir(cwd: Path, args: list[str]) -> Path:
    targets = [arg for arg in args if not arg.startswith("-")]
    if not targets:
        return Path.home() if not args else cwd
    target = resolve(cwd, targets[0])
    return target if target.is_dir() else cwd


def resolve(base: Path, token: str) -> Path:
    path = Path(os.path.expandvars(token)).expanduser()
    return path if path.is_absolute() else base / path


def parse_opts(
    args: list[str], short_arg: frozenset[str], long_arg: frozenset[str]
) -> tuple[Opts, list[str]]:
    """getopt처럼 옵션과 위치 인자를 나눈다. 묶인 짧은 옵션(-rn)과 `--a=b`, `--a b`를 안다."""
    opts: Opts = []
    positional: list[str] = []
    index = 0
    only_positional = False
    while index < len(args):
        arg = args[index]
        if only_positional or arg == "-" or not arg.startswith("-"):
            positional.append(arg)
        elif arg == "--":
            only_positional = True
        elif arg.startswith("--"):
            name, has_value, value = arg[2:].partition("=")
            if has_value:
                opts.append((name, value))
            elif name in long_arg and index + 1 < len(args):
                index += 1
                opts.append((name, args[index]))
            else:
                opts.append((name, None))
        else:
            for offset in range(1, len(arg)):
                flag = arg[offset]
                if flag in short_arg:
                    value = arg[offset + 1 :]
                    if not value and index + 1 < len(args):
                        index += 1
                        value = args[index]
                    opts.append((flag, value))
                    break
                opts.append((flag, None))
        index += 1
    return opts, positional


def values(opts: Opts, *names: str) -> list[str]:
    return [value for name, value in opts if name in names and value is not None]


def has(opts: Opts, *names: str) -> bool:
    return any(name in names for name, _ in opts)


def match_any(patterns: list[str], *subjects: str) -> bool:
    return any(
        fnmatch.fnmatchcase(subject, pattern) for pattern in patterns for subject in subjects
    )


def plain(path: str) -> str:
    return path[2:] if path.startswith("./") else path


def check_command(
    command_name: str, args: list[str], cwd: Path, producer: list[str] | None, depth: int
) -> str | None:
    if command_name in SHELLS:
        script = shell_script(args)
        return None if script is None else find_recursive_read(script, cwd, depth + 1)
    if command_name == "eval":
        return find_recursive_read(" ".join(args), cwd, depth + 1)
    scan = build_scan(command_name, args, producer)
    if scan is not None:
        reason = run_scan(scan, cwd)
        if reason is not None:
            return reason
    if command_name in CONTENT_READERS:
        return check_glob_args(command_name, args, cwd)
    return None


def shell_script(args: list[str]) -> str | None:
    for index, arg in enumerate(args[:-1]):
        if arg.startswith("-") and not arg.startswith("--") and "c" in arg:
            return args[index + 1]
    return None


def build_scan(command_name: str, args: list[str], producer: list[str] | None) -> Scan | None:
    builders: dict[str, Callable[[list[str]], Scan | None]] = {
        "rg": lambda a: rg_scan(a, as_producer=False),
        "ag": ag_scan,
        "ack": ack_scan,
        "git": lambda a: git_scan(a, as_producer=False),
        "find": lambda a: find_scan(a, as_producer=False),
        "fd": lambda a: fd_scan(a, as_producer=False),
        "fdfind": lambda a: fd_scan(a, as_producer=False),
        "tar": tar_scan,
        "bsdtar": tar_scan,
        "gtar": tar_scan,
        "zip": zip_scan,
        "diff": diff_scan,
    }
    if command_name in GREP_FAMILY:
        return grep_scan(command_name, args)
    if command_name == "xargs":
        return xargs_scan(args, producer)
    builder = builders.get(command_name)
    return None if builder is None else builder(args)


def grep_scan(command_name: str, args: list[str]) -> Scan | None:
    opts, positional = parse_opts(args, GREP_SHORT_ARG, GREP_LONG_ARG)
    recursive = (
        command_name == "rgrep"
        or has(opts, "r", "R", "recursive", "dereference-recursive")
        or "recurse" in values(opts, "d", "directories")
    )
    if not recursive:
        return None
    if not has(opts, "e", "f", "regexp", "file"):
        positional = positional[1:]
    includes = values(opts, "include")
    excludes = values(opts, "exclude")
    exclude_dirs = values(opts, "exclude-dir")

    # grep은 --include·--exclude를 파일 이름(basename)에 맞춘다.
    def reads(_path: str, name: str) -> bool:
        if includes and not match_any(includes, name):
            return False
        return not match_any(excludes, name)

    return Scan(
        tool=f"{command_name} -r",
        hint="`--exclude='.env*'`",
        roots=positional or ["."],
        reads=reads,
        prune=lambda name, _path: match_any(exclude_dirs, name),
    )


def rg_scan(args: list[str], *, as_producer: bool) -> Scan | None:
    opts, positional = parse_opts(args, RG_SHORT_ARG, RG_LONG_ARG)
    files_mode = has(opts, "files")
    if files_mode != as_producer:
        return None
    if not files_mode and not has(opts, "e", "f", "regexp", "file"):
        positional = positional[1:]
    hidden = False
    unrestricted = 0
    for name, _ in opts:
        if name in ("hidden", "."):
            hidden = True
        elif name == "no-hidden":
            hidden = False
        elif name in ("u", "unrestricted"):
            unrestricted += 1
    # rg 문서: -uu는 --no-ignore --hidden이다. -u 하나는 숨김 파일을 계속 건너뛴다.
    hidden = hidden or unrestricted >= 2
    globs = [(value, name == "iglob") for name, value in opts if name in ("g", "glob", "iglob")]
    globs = [(value, folded) for value, folded in globs if value is not None]
    typed = has(opts, "t", "type") and not has(opts, "type-add")

    # rg 문서: -g는 다른 무시 규칙보다 우선한다. 양의 glob이 하나라도 있으면 맞는 파일만 읽는다.
    # rg 기본 타입 중 값 파일 이름에 맞는 것은 없어 -t를 주면 값 파일을 읽지 않는다.
    # .gitignore에 든 값 파일은 rg가 건너뛰지만, git 밖 폴더와 구분하지 않고 읽는다고 본다.
    def reads(path: str, name: str) -> bool:
        decision: bool | None = None
        for pattern, folded in globs:
            negated = pattern.startswith("!")
            body = pattern[1:] if negated else pattern
            subjects = (name, plain(path)) if "/" in body else (name,)
            if folded:
                body = body.lower()
                subjects = tuple(subject.lower() for subject in subjects)
            if match_any([body], *subjects):
                decision = not negated
        if decision is not None:
            return decision
        if any(not pattern.startswith("!") for pattern, _ in globs) or typed:
            return False
        return hidden

    return Scan(
        tool="rg --files" if files_mode else "rg",
        hint="`-g '!.env*'`",
        roots=positional or ["."],
        reads=reads,
    )


def ag_scan(args: list[str]) -> Scan | None:
    opts, positional = parse_opts(args, AG_SHORT_ARG, AG_LONG_ARG)
    if has(opts, "g"):
        return None
    hidden = has(opts, "hidden", "u", "unrestricted")
    ignores = values(opts, "ignore")
    ignore_dirs = values(opts, "ignore-dir")
    file_regexes = values(opts, "G", "file-search-regex")

    def reads(path: str, name: str) -> bool:
        if match_any(ignores, name):
            return False
        if file_regexes and not any(regex_search(regex, plain(path)) for regex in file_regexes):
            return False
        return hidden

    return Scan(
        tool="ag",
        hint="`--ignore '.env*'`",
        roots=positional[1:] or ["."],
        reads=reads,
        prune=lambda name, _path: match_any(ignore_dirs, name),
    )


def regex_search(pattern: str, subject: str) -> bool:
    try:
        return re.search(pattern, subject) is not None
    except re.error:
        return True


def ack_scan(args: list[str]) -> Scan | None:
    opts, positional = parse_opts(args, ACK_SHORT_ARG, ACK_LONG_ARG)
    if has(opts, "g", "f"):
        return None
    if not has(opts, "match"):
        positional = positional[1:]
    filters = values(opts, "ignore-file")
    typed = any(not value.startswith("no") for value in values(opts, "t", "type"))

    # ack은 숨김 파일도 읽는다고 보고, --ignore-file 필터(is·ext·match)로 뺀 것만 통과시킨다.
    def reads(_path: str, name: str) -> bool:
        for spec in filters:
            kind, _, value = spec.partition(":")
            if kind == "is" and name == value:
                return False
            if kind == "ext" and any(name.endswith(f".{ext}") for ext in value.split(",")):
                return False
            if kind == "match" and regex_search(value, name):
                return False
        return not typed

    return Scan(
        tool="ack",
        hint="`--ignore-file=match:^\\.env`",
        roots=positional or ["."],
        reads=reads,
    )


def git_scan(args: list[str], *, as_producer: bool) -> Scan | None:
    index = 0
    base: Path | None = None
    while index < len(args) and args[index].startswith("-"):
        if args[index] == "-C" and index + 1 < len(args):
            base = Path(args[index + 1]).expanduser()
            index += 2
        elif args[index] in ("-c", "--git-dir", "--work-tree", "--namespace"):
            index += 2
        else:
            index += 1
    if index >= len(args):
        return None
    subcommand, rest = args[index], args[index + 1 :]
    if subcommand == "ls-files" and as_producer:
        if not {"-o", "--others"} & set(rest):
            return None
        return Scan(
            tool="git ls-files --others",
            hint="`--exclude-standard`",
            roots=[arg for arg in rest if not arg.startswith("-")] or ["."],
            reads=lambda _path, _name: "--exclude-standard" not in rest,
            base=base,
        )
    # git grep은 추적 파일만 읽는다. --untracked·--no-index일 때만 작업 폴더 파일을 읽는다.
    if subcommand != "grep" or as_producer or not {"--untracked", "--no-index"} & set(rest):
        return None
    opts, positional = parse_opts(rest, GIT_GREP_SHORT_ARG, GIT_GREP_LONG_ARG)
    if not has(opts, "e", "f", "regexp", "file"):
        positional = positional[1:]
    excludes = [
        re.sub(r"^:(?:!|\^|\(exclude\))", "", spec)
        for spec in positional
        if re.match(r":(?:!|\^|\(exclude\))", spec)
    ]
    roots = [spec for spec in positional if not spec.startswith(":")]
    return Scan(
        tool="git grep --untracked",
        hint="`-- ':!*.env*'`",
        roots=roots or ["."],
        reads=lambda path, name: not match_any(excludes, name, plain(path)),
        base=base,
    )


@dataclass
class FindFilter:
    """find 식에서 값 파일 판정에 쓰는 부분만 모은다. -o로 묶은 식은 근사로 본다."""

    positive: list[tuple[str, str]]
    negative: list[tuple[str, str]]
    pruned: list[tuple[str, str]]
    max_depth: int | None = None
    only_dirs: bool = False
    reads_content: bool = False


FIND_TESTS = frozenset(
    {"-name", "-iname", "-path", "-ipath", "-wholename", "-iwholename", "-regex", "-iregex"}
)


def parse_find(expression: list[str]) -> FindFilter:
    result = FindFilter(positive=[], negative=[], pruned=[])
    negate = False
    index = 0
    while index < len(expression):
        word = expression[index]
        following = expression[index + 1] if index + 1 < len(expression) else None
        if word in ("!", "-not"):
            negate = True
            index += 1
            continue
        if word in ("-exec", "-execdir", "-ok", "-okdir"):
            end = index + 1
            while end < len(expression) and expression[end] not in (";", "+"):
                end += 1
            inner = strip_wrappers(expression[index + 1 : end])
            if inner and Path(inner[0]).name in CONTENT_READERS:
                result.reads_content = True
            index = end + 1
        elif word in FIND_TESTS and following is not None:
            pruned = index + 2 < len(expression) and expression[index + 2] == "-prune"
            target = result.negative if negate else result.pruned if pruned else result.positive
            target.append((word, following))
            index += 2
        elif word == "-maxdepth" and following is not None:
            result.max_depth = int(following) if following.isdigit() else None
            index += 2
        elif word == "-type" and following is not None:
            result.only_dirs = following == "d" and not negate
            index += 2
        else:
            index += 1
        negate = False
    if "-o" in expression or "-or" in expression:
        result.only_dirs = False
    return result


def find_test_matches(test: str, pattern: str, path: str, name: str) -> bool:
    folded = test.startswith("-i")
    kind = test.lstrip("-i") if folded else test.lstrip("-")
    subject = name if kind == "name" else path
    if folded:
        pattern, subject = pattern.lower(), subject.lower()
    if kind == "regex":
        try:
            return re.fullmatch(pattern, subject) is not None
        except re.error:
            return True
    return fnmatch.fnmatchcase(subject, pattern)


def find_scan(args: list[str], *, as_producer: bool) -> Scan | None:
    index = 0
    while index < len(args) and not args[index].startswith("-") and args[index] not in "(!),":
        index += 1
    roots, expression = args[:index], args[index:]
    parsed = parse_find(expression)
    if not (parsed.reads_content or as_producer) or parsed.only_dirs:
        return None

    def reads(path: str, name: str) -> bool:
        if any(find_test_matches(test, pattern, path, name) for test, pattern in parsed.negative):
            return False
        return not parsed.positive or any(
            find_test_matches(test, pattern, path, name) for test, pattern in parsed.positive
        )

    return Scan(
        tool="find | xargs" if as_producer else "find -exec",
        hint="`! -name '.env*'`",
        roots=roots or ["."],
        reads=reads,
        prune=lambda name, path: any(
            find_test_matches(test, pattern, path, name) for test, pattern in parsed.pruned
        ),
        max_depth=parsed.max_depth,
    )


def fd_scan(args: list[str], *, as_producer: bool) -> Scan | None:
    exec_at = next(
        (i for i, arg in enumerate(args) if arg in ("-x", "-X", "--exec", "--exec-batch")), None
    )
    command = strip_wrappers(args[exec_at + 1 :]) if exec_at is not None else []
    if not as_producer and not (command and Path(command[0]).name in CONTENT_READERS):
        return None
    opts, positional = parse_opts(args[:exec_at], FD_SHORT_ARG, FD_LONG_ARG)
    hidden = has(opts, "H", "hidden", "u", "unrestricted")
    excludes = values(opts, "E", "exclude")
    extensions = values(opts, "e", "extension")
    glob_mode = has(opts, "g", "glob")
    pattern = positional[0] if positional else ""

    def reads(_path: str, name: str) -> bool:
        if match_any(excludes, name) or not hidden:
            return False
        if extensions and not any(name.endswith(f".{ext}") for ext in extensions):
            return False
        if not pattern:
            return True
        return fnmatch.fnmatchcase(name, pattern) if glob_mode else regex_search(pattern, name)

    return Scan(
        tool="fd",
        hint="`-E '.env*'`",
        roots=positional[1:] or ["."],
        reads=reads,
        prune=lambda name, _path: match_any(excludes, name),
    )


def ls_scan(args: list[str]) -> Scan | None:
    opts, positional = parse_opts(args, frozenset(), frozenset())
    if not has(opts, "a", "A", "all", "almost-all"):
        return None
    return Scan(
        tool="ls -a | xargs",
        hint="파일 이름을 직접 적는 방식",
        roots=positional or ["."],
        reads=lambda _path, _name: True,
        max_depth=None if has(opts, "R", "recursive") else 1,
    )


def xargs_scan(args: list[str], producer: list[str] | None) -> Scan | None:
    index = 0
    with_value = {"-n", "-L", "-P", "-s", "-I", "-d", "-E", "-a", "-R", "-S", "-J"}
    while index < len(args) and args[index].startswith("-"):
        index += 2 if args[index] in with_value else 1
    command = strip_wrappers(args[index:])
    if not producer or not command or Path(command[0]).name not in CONTENT_READERS:
        return None
    name, producer_args = Path(producer[0]).name, producer[1:]
    if name == "find":
        return find_scan(producer_args, as_producer=True)
    if name == "rg":
        return rg_scan(producer_args, as_producer=True)
    if name in ("fd", "fdfind"):
        return fd_scan(producer_args, as_producer=True)
    if name == "git":
        return git_scan(producer_args, as_producer=True)
    if name == "ls":
        return ls_scan(producer_args)
    return None


def tar_scan(args: list[str]) -> Scan | None:
    if not args:
        return None
    tokens = list(args)
    # 옛 형식(`tar czf - dir`)은 첫 인자가 짧은 옵션 묶음이다.
    if not tokens[0].startswith("-"):
        tokens[0] = f"-{tokens[0]}"
    opts, positional = parse_opts(tokens, TAR_SHORT_ARG, TAR_LONG_ARG)
    if not has(opts, "c", "r", "u", "create", "append", "update"):
        return None
    excludes = values(opts, "exclude")
    directories = values(opts, "C", "directory")
    return Scan(
        tool="tar -c",
        hint="`--exclude='.env*'`",
        roots=positional,
        reads=lambda path, name: not match_any(excludes, name, path, plain(path)),
        base=Path(directories[-1]).expanduser() if directories else None,
    )


def zip_scan(args: list[str]) -> Scan | None:
    recursive = False
    excludes: list[str] = []
    includes: list[str] = []
    positional: list[str] = []
    index = 0
    while index < len(args):
        arg = args[index]
        index += 1
        if arg in ("-x", "--exclude", "-i", "--include"):
            target = excludes if arg in ("-x", "--exclude") else includes
            while index < len(args) and not args[index].startswith("-"):
                target.append(args[index])
                index += 1
        elif arg == "-" or not arg.startswith("-"):
            positional.append(arg)
        elif arg.startswith("--"):
            recursive = recursive or arg in ("--recurse-paths", "--recurse-patterns")
        else:
            recursive = recursive or "r" in arg or "R" in arg
            if arg in ("-b", "-n", "-t", "-tt", "-O", "-P", "-Z", "-s"):
                index += 1
    if len(positional) < 2:
        return None

    # zip은 -x·-i 패턴을 저장 경로 전체(local/.env)에 맞춘다.
    def reads(path: str, _name: str) -> bool:
        stored = plain(path)
        if includes and not match_any(includes, stored):
            return False
        return not match_any(excludes, stored)

    return Scan(
        tool="zip",
        hint="`-x '*.env*'`",
        roots=positional[1:],
        reads=reads,
        max_depth=None if recursive else 0,
    )


def diff_scan(args: list[str]) -> Scan | None:
    opts, positional = parse_opts(args, DIFF_SHORT_ARG, DIFF_LONG_ARG)
    if not has(opts, "r", "recursive"):
        return None
    excludes = values(opts, "x", "exclude")
    return Scan(
        tool="diff -r",
        hint="`--exclude='.env*'`",
        roots=positional,
        reads=lambda _path, name: not match_any(excludes, name),
    )


def check_glob_args(command_name: str, args: list[str], cwd: Path) -> str | None:
    """`cat local/.*`처럼 셸 glob이 값 파일까지 펼쳐지면 막는다."""
    for arg in args:
        if arg.startswith("-") or not GLOB_CHARS.search(arg):
            continue
        for hit in expand_glob(arg, cwd):
            if is_secret_file(Path(hit).name):
                return (
                    f"`{command_name} {arg}`의 glob이 `{plain(hit)}`(실제 값 파일)까지 펼쳐진다. "
                    "숨김 파일을 펼치지 않게 파일 이름을 직접 적는다."
                )
    return None


def expand_glob(pattern: str, base: Path) -> list[str]:
    expanded = str(Path(pattern).expanduser()) if pattern.startswith("~") else pattern
    hits: list[str] = []
    # 셸처럼 `*`가 숨김 파일을 펼치지 않는 glob 모듈을 쓴다. Path.glob은 숨김 파일도 펼친다.
    for hit in glob.iglob(expanded, root_dir=base, recursive=True):  # noqa: PTH207  # 셸과 같은 숨김 파일 규칙이 필요하다
        hits.append(hit)
        if len(hits) >= SCAN_MAX_ENTRIES:
            break
    return hits


def run_scan(scan: Scan, cwd: Path) -> str | None:
    base = resolve(cwd, str(scan.base)) if scan.base is not None else cwd
    deadline = time.monotonic() + SCAN_MAX_SECONDS
    budget = [SCAN_MAX_ENTRIES]
    for root in expand_roots(scan.roots, base):
        if not root_may_read(scan, root):
            continue
        found = walk(scan, root, resolve(base, root), deadline, budget)
        if found == SCAN_LIMIT:
            return (
                f"`{scan.tool}` 대상 `{root}` 아래가 커서 값 파일(.env 등)이 있는지 다 확인하지 "
                f"못했다(상한 {SCAN_MAX_ENTRIES}개·{SCAN_MAX_SECONDS:g}초·깊이 {SCAN_MAX_DEPTH}). "
                f"{scan.hint}를 붙여 값 파일을 빼거나 경로를 좁힌다."
            )
        if found is not None:
            return (
                f"`{scan.tool}`가 `{plain(found)}`(실제 값 파일)를 읽는다. "
                f"{scan.hint}를 붙여 값 파일을 빼거나 경로를 좁힌다."
            )
    return None


def expand_roots(roots: list[str], base: Path) -> list[str]:
    expanded: list[str] = []
    for root in roots:
        if GLOB_CHARS.search(root):
            expanded.extend(expand_glob(root, base))
        else:
            expanded.append(root)
    return expanded


def root_may_read(scan: Scan, root: str) -> bool:
    """명령 옵션이 이 경로 아래 값 파일을 이미 모두 빼면 탐색하지 않는다."""
    root_name = Path(root).name
    if is_secret_file(root_name):
        return scan.reads(root, root_name)
    prefix = root.rstrip("/") or root
    return any(
        scan.reads(path, name)
        for name in REPRESENTATIVE_NAMES
        for path in (f"{prefix}/{name}", f"{prefix}/sub/{name}")
    )


def walk(scan: Scan, root: str, start: Path, deadline: float, budget: list[int]) -> str | None:
    """값 파일을 처음 찾은 표시 경로, 상한에 걸리면 SCAN_LIMIT, 없으면 None."""
    if not start.is_dir():
        found = start.exists() and is_secret_file(start.name) and scan.reads(root, start.name)
        return root if found else None
    stack = [(start, root.rstrip("/") or root, 0)]
    while stack:
        directory, shown, depth = stack.pop()
        if depth > SCAN_MAX_DEPTH:
            return SCAN_LIMIT
        if scan.max_depth is not None and depth + 1 > scan.max_depth:
            continue
        try:
            with os.scandir(directory) as iterator:
                entries = list(iterator)
        except OSError:
            continue
        budget[0] -= len(entries)
        if budget[0] < 0 or time.monotonic() > deadline:
            return SCAN_LIMIT
        for entry in entries:
            path = f"{shown}/{entry.name}" if shown != "/" else f"/{entry.name}"
            if entry.is_dir(follow_symlinks=False):
                if entry.name in SCAN_SKIP_DIRS:
                    continue
                if scan.prune is not None and scan.prune(entry.name, path):
                    continue
                stack.append((Path(entry.path), path, depth + 1))
            elif is_secret_file(entry.name) and scan.reads(path, entry.name):
                return path
    return None


def main() -> int:
    try:
        payload = json.load(sys.stdin)
    except json.JSONDecodeError:
        return 0
    # 검사 도중 예상하지 못한 오류가 나면 통과시키지 않고 막는다. 종료 코드 1은 차단이 아니라서
    # 그대로 두면 hook이 고장 난 동안 검사가 조용히 꺼진다.
    try:
        command = payload.get("tool_input", {}).get("command", "")
        if not isinstance(command, str):
            return 0
        cwd = payload.get("cwd")
        reason = find_violation(command, cwd if isinstance(cwd, str) and cwd else None)
    except Exception as error:  # noqa: BLE001  # 어떤 오류든 검사를 못 한 것이므로 막는다
        sys.stderr.write(
            "비밀값 노출 차단 (.claude/hooks/guard-secrets.py): 명령을 검사하지 못해 막는다"
            f"({type(error).__name__}: {error}). hook을 고친 뒤 다시 실행한다.\n"
        )
        return 2
    if reason is None:
        return 0
    sys.stderr.write(f"비밀값 노출 차단 (.claude/hooks/guard-secrets.py): {reason}\n")
    return 2


if __name__ == "__main__":
    sys.exit(main())
