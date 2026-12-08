import { execFile } from "node:child_process";
import { basename } from "node:path";

export interface DetectedGitContext {
  project: string;
  branch: string;
}

function runGit(args: string[], cwd: string): Promise<string | null> {
  return new Promise((resolve) => {
    execFile(
      "git",
      args,
      { cwd, timeout: 1500, windowsHide: true },
      (err, stdout) => {
        if (err) {
          resolve(null);
          return;
        }
        const trimmed = stdout.trim();
        resolve(trimmed || null);
      },
    );
  });
}

/**
 * Best-effort detection of current repository name and git branch from cwd.
 * Never throws; returns empty strings if cwd is not inside a git worktree.
 */
export async function detectGitContext(cwd: string = process.cwd()): Promise<DetectedGitContext> {
  const [topLevel, branch] = await Promise.all([
    runGit(["rev-parse", "--show-toplevel"], cwd),
    runGit(["rev-parse", "--abbrev-ref", "HEAD"], cwd),
  ]);

  const project = topLevel ? basename(topLevel) : "";
  const resolvedBranch = branch && branch !== "HEAD" ? branch : "";
  return { project, branch: resolvedBranch };
}
