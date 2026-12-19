"""
Save files to a GitHub repo through the REST API (contents endpoint) – used for the daily data ZIP and the
win/loss report. Needs secrets GH_TOKEN (fine-grained token, Contents: read & write on the repo) and optionally
GH_REPO (default realguru31/dhorb) and GH_DATA_BRANCH (default "data").
Files go to a separate branch so daily commits never touch the code branch Streamlit deploys from.
"""
import base64

import requests

API = "https://api.github.com"


class GitHubStore:
    def __init__(self, token, repo="realguru31/dhorb", branch="data"):
        self.repo, self.branch = repo, branch
        self.h = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                  "X-GitHub-Api-Version": "2022-11-28"}
        self._branch_ok = False

    def _ensure_branch(self):
        if self._branch_ok:
            return
        r = requests.get(f"{API}/repos/{self.repo}/git/ref/heads/{self.branch}", headers=self.h, timeout=20)
        if r.status_code == 404:
            info = requests.get(f"{API}/repos/{self.repo}", headers=self.h, timeout=20)
            info.raise_for_status()
            base = info.json()["default_branch"]
            ref = requests.get(f"{API}/repos/{self.repo}/git/ref/heads/{base}", headers=self.h, timeout=20)
            ref.raise_for_status()
            c = requests.post(f"{API}/repos/{self.repo}/git/refs", headers=self.h, timeout=20,
                              json={"ref": f"refs/heads/{self.branch}", "sha": ref.json()["object"]["sha"]})
            c.raise_for_status()
        else:
            r.raise_for_status()
        self._branch_ok = True

    def get(self, path):
        """(bytes, sha) of a file on the data branch, or (None, None) if it doesn't exist"""
        self._ensure_branch()
        r = requests.get(f"{API}/repos/{self.repo}/contents/{path}", headers=self.h, timeout=30,
                         params={"ref": self.branch})
        if r.status_code == 404:
            return None, None
        r.raise_for_status()
        j = r.json()
        if j.get("content"):
            return base64.b64decode(j["content"]), j["sha"]
        # files over 1 MB come without content: fetch the raw blob
        b = requests.get(f"{API}/repos/{self.repo}/git/blobs/{j['sha']}", headers=self.h, timeout=30)
        b.raise_for_status()
        return base64.b64decode(b.json()["content"]), j["sha"]

    def put(self, path, data, message):
        """create or replace one file on the data branch; returns True on success"""
        _, sha = self.get(path)
        body = {"message": message, "content": base64.b64encode(data).decode(), "branch": self.branch}
        if sha:
            body["sha"] = sha
        r = requests.put(f"{API}/repos/{self.repo}/contents/{path}", headers=self.h, timeout=60, json=body)
        r.raise_for_status()
        return True
