import os
from github import Github, GithubException


class GitHubService:
    def __init__(self):
        self.client = Github(os.environ["GITHUB_TOKEN"])
        self.org = os.environ["GITHUB_ORG"]

    def create_branch(self, repo_name: str, branch_name: str, base: str = "main") -> dict:
        repo = self.client.get_repo(f"{self.org}/{repo_name}")
        base_sha = repo.get_branch(base).commit.sha
        repo.create_git_ref(ref=f"refs/heads/{branch_name}", sha=base_sha)
        return {"repo": repo_name, "branch": branch_name, "base": base}

    def create_pr(
        self,
        repo_name: str,
        title: str,
        body: str,
        head: str,
        base: str = "main",
    ) -> dict:
        repo = self.client.get_repo(f"{self.org}/{repo_name}")
        pr = repo.create_pull(title=title, body=body, head=head, base=base)
        return {"pr_number": pr.number, "pr_url": pr.html_url, "title": title}

    def merge_pr(self, repo_name: str, pr_number: int) -> dict:
        repo = self.client.get_repo(f"{self.org}/{repo_name}")
        pr = repo.get_pull(pr_number)
        result = pr.merge(merge_method="squash")
        return {"merged": result.merged, "sha": result.sha}

    def create_repo(self, repo_name: str, description: str = "") -> dict:
        org = self.client.get_organization(self.org)
        repo = org.create_repo(
            name=repo_name,
            description=description,
            private=True,
            auto_init=True,
        )
        return {"repo_name": repo.name, "clone_url": repo.clone_url}
