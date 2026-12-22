"""Check the exact Git index or a clean export; print locations, never matched secrets."""
from pathlib import Path
import argparse
import hashlib
import json
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
DOCS = {'architecture.md', 'installation.md', 'acceptance.md', 'session-experience.md', 'interaction-design.md',
        'quality-review.md', 'regression-suite.md',
        'feishu-api-contract.md', 'release-readme.md', 'THIRD_PARTY_NOTICES.md',
        'source-lock.json', 'host-contract.json', 'feature-host-contract.json'}
SCRIPTS = {'build_release.py', 'build_preview.py', 'verify.py', 'verify_container.py',
           'verify_regressions.py',
           'doctor.py',
           'verify_host.py', 'host_smoke.py', 'verify_preview.cjs', 'fetch_references.py',
           'generate_activity_asset.py', 'check_public_tree.py'}
ROOT_FILES = {'.gitignore', '.gitattributes', 'README.md', 'README.en.md', 'LICENSE', 'ACKNOWLEDGEMENTS.md', 'pyproject.toml',
              'plugin.yaml', '__init__.py'}
# Reviewed artwork, synthetic UI and cropped live test captures; changes require review.
ASSET_SHA256 = {'assets/agentloop.png': '1acc745d49d01473fae77133958940d8d6542b995900744a5d1071d7eab3f5d1',
 'assets/cover.png': '9872e9697c914b103df9ee8745a5d6755a9383df1be6b283f62b518632fbf6b3',
 'assets/sessions.png': '8ba1c8d46b84ae42873dd7d1c4ba887d5555031d6f21faf43b5bc22aa457667d',
 'assets/streaming.png': 'faf8fc8ba97d79e96677f8bdbcf931260ddbc9f6c68e4e5280bec62ea40a5021'}
ASSET_SHA256.update({
    'assets/feishu-web.png': '8340d6cb2b94c0514f14bad4ae4d2298cf7dc4b7d4291198943fe16885b6714e',
    'assets/feishu-web-demo.gif': 'f7145e00385939d9f7af83896be0ca8af260bccf17c333479948edfee13d5341',
    'assets/starflow-studio-demo.gif': '746c9921118cb48aa81b6a52ffbf382aa4cc668b81183e914e15dd2de4942693',
})
ASSET_SHA256.update({
    'src/moonawn_feishu/art/horizon.gif': '5cf9a88739c01fcff8973af6caae44737ef1ec1404a5156f4199cc9b0f43c7b7',
    'src/moonawn_feishu/art/horizon.png': 'eadf3755f0fbd7bb4442ae341db95d098241c5ba2d5c9940c075e361c3cd0a3a',
    'src/moonawn_feishu/art/lunar.gif': 'a217b2267e1ae491d188973ecb199f281196f2cd276ac4705e9ca48282eb59d6',
    'src/moonawn_feishu/art/lunar.png': 'c5d5ae83ed5a35ab7306498ec08e466d96a5eea8ffa8e52610983dae50d0f968',
    'src/moonawn_feishu/art/orrery.gif': '5b0bae5ba37f9909ab130a694e64ca36add1c07547c1886f11a4b9c63d4ed8a8',
    'src/moonawn_feishu/art/orrery.png': '87d32dccecccf2b0aad13015ef8074ca71c831e72f7f44b8e3580399662d5061',
    'src/moonawn_feishu/art/aurora.gif': 'cc33e0fb38f4689ba5b623af28e10d9f8d68ffe8f16dc997e603a78ccdff117b',
    'src/moonawn_feishu/art/aurora.png': 'e9d1fe8f532e00d89f17e6ed3bb99251339fbd358ea1e3085f2acc7a2d9d89c1',
    'src/moonawn_feishu/art/atlas.gif': '8a2bafacef30e9b2a5a22a8110b63020ca7ad6fd30c3753d41a1453af9d8f699',
    'src/moonawn_feishu/art/atlas.png': 'decc98963545dbf6af5f7d5be1ec40ec2a00bd954fb000b3524633fc8a2e9250',
    'src/moonawn_feishu/art/eclipse.gif': '258a048f164493177ac423b3da38381c9e42e0add57b4a2c5283bb475c313c73',
    'src/moonawn_feishu/art/eclipse.png': '14f4d521dcca40f4337f076eececc8f916fafa8092cb3985bc9a0da925c16951',
    'src/moonawn_feishu/art/dust-still.png': 'cdd92ebb958b39d20c537bab972929f2f6afe8667ebfb41cbf8152c36d889071',
    'src/moonawn_feishu/art/dust-tool.gif': '5a36256b9c88a5678dd482b64fd9844f2ec6cb3cb4de6144a8e985c58856579a',
    'src/moonawn_feishu/art/dust-wait.gif': '42a3d961e01cbf9be609d0dd9563ecea6be75126d0304c420f4623cc76c7f1ad',
    'src/moonawn_feishu/art/dust-write.gif': '38834fb01fa9d1b1b2649264ce272e3c1d921aa37d3272371bfbe1cda3d40414',
    'src/moonawn_feishu/art/veil-still.png': '943b8fb4ae7b48ee88af2a63fe7b5913abb4f69231ec415d1713072e22016660',
    'src/moonawn_feishu/art/veil-tool.gif': '43eb6646c0cbaac065e03d284f9d942692ea1f0200195e2c6ae782f0305ca7a8',
    'src/moonawn_feishu/art/veil-wait.gif': '46739e83c627bdb6656be2996367e6a8bd3fb5fd163d72050fa10cd49e710d73',
    'src/moonawn_feishu/art/veil-write.gif': 'fb15b7ed1cb9d3a58a44663fc08cc00b564257acd2bfe49093dd9bc5ca1e0ac6',
    'src/moonawn_feishu/art/starflow-error.png': '9b72333f6adb4a4f605ffda5ed6adfc897b5b012f250d8d59073b7dbd084bc46',
    'src/moonawn_feishu/art/starflow-pause.png': 'da8d3148f2f893da8ecde0e4d6721cd6e8be1d63fb30f8984f6ec5ad2ccd0a69',
    'src/moonawn_feishu/art/starflow-tool.gif': 'c7c6d7efa1d05862d1f6baf001fe6c6fb138bfd423cae299cfdded21836ba2c8',
    'src/moonawn_feishu/art/starflow-write.gif': '9a49796837ebc5e6d3373df1472d6b3c83c430129d976935b6f0a0232e60b00c',
    'src/moonawn_feishu/art/starflow.gif': '599b75dfec52fc9164b38839c6eddeb353f017c876b267ccae6470f07e8f3798',
    'src/moonawn_feishu/art/starflow.png': '501818bbfec6f97289180bcf4d35ad2a7257f27f28a128eb98134f89684288ce',
    'src/moonawn_feishu/art/galaxy.gif': 'e39f3a00bdebfef681208114a487f88b2b6cb6dd9163c7f88765fb186a04ee1b',
    'src/moonawn_feishu/art/galaxy.png': 'b0d38e16ceeb7fd8dd0a92d0eff809238984befc9840adab91bd2fe0f07ebde6',
})
PATTERNS = {
    'live_feishu_id': r'\b(?:oc|ou|om|omt|cli)_x?[a-f0-9]{16,}\b',
    'personal_home': r'/(?:Users|home)/(?!private\b|example\b|demo\b|user\b)[A-Za-z0-9_.-]+',
    'tenant_url': r'https?://(?!open\.|www\.)[a-z0-9-]+\.feishu\.cn',
    'github_token': r'\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{30,})',
    'api_key': r'\bsk-[A-Za-z0-9_-]{24,}',
    'aws_key': r'\b(?:AKIA|ASIA)[A-Z0-9]{16}\b',
    'private_key': r'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----',
    'credential_url': r'https?://[^\s/:]+:[^\s/@]+@',
    'email': r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b',
}


def allowed(name):
    p = Path(name)
    if name in ROOT_FILES or name in ASSET_SHA256 or name in {'.github/workflows/ci.yml', 'assets/README.md'}:
        return True
    return ((p.parent.as_posix() == 'src/moonawn_feishu' and p.suffix == '.py')
            or (p.parent.as_posix() == 'tests' and p.name.startswith('test_') and p.suffix == '.py')
            or (p.parent.as_posix() == 'tests/fixtures' and p.suffix == '.json')
            or (p.parent.as_posix() == 'docs' and p.name in DOCS)
            or (p.parent.as_posix() == 'scripts' and p.name in SCRIPTS)
            or name in {'preview/template.html', 'preview/starflow.html'})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tree', type=Path, help='Inspect all files in a fresh export instead of the Git index')
    args = parser.parse_args()
    if args.tree:
        files = {p.relative_to(args.tree).as_posix(): p.read_bytes()
                 for p in args.tree.rglob('*') if p.is_file()}
    else:
        names = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
        files = {name: subprocess.check_output(['git', 'show', ':' + name], cwd=ROOT)
                 for name in names if name}
    failures = []
    if not files:
        failures.append({'rule': 'empty_tree'})
    for name, data in files.items():
        if not allowed(name):
            failures.append({'path': name, 'rule': 'not_in_public_allowlist'})
        if name in ASSET_SHA256:
            signature = b'GIF89a' if name.endswith('.gif') else b'\x89PNG\r\n\x1a\n'
            if (hashlib.sha256(data).hexdigest() != ASSET_SHA256[name]
                    or not data.startswith(signature)):
                failures.append({'path': name, 'rule': 'unreviewed_image'})
            continue
        try:
            text = data.decode('utf-8')
        except UnicodeDecodeError:
            failures.append({'path': name, 'rule': 'unexpected_binary'})
            continue
        for rule, pattern in PATTERNS.items():
            for match in re.finditer(pattern, text, re.I if rule == 'tenant_url' else 0):
                failures.append({'path': name, 'line': text.count('\n', 0, match.start()) + 1, 'rule': rule})
    print(json.dumps({'files_checked': len(files), 'passed': not failures, 'findings': failures}, indent=2))
    return bool(failures)


if __name__ == '__main__':
    raise SystemExit(main())
