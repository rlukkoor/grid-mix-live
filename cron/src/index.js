// Starts the GitHub Actions jobs on time. GitHub's own schedules never fired for this repo,
// so Cloudflare's cron triggers call the same "run workflow" API that `gh workflow run` uses.
const REPO = 'rlukkoor/grid-mix-live';

async function dispatch(env, workflow) {
  const r = await fetch(`https://api.github.com/repos/${REPO}/actions/workflows/${workflow}/dispatches`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${env.GITHUB_TOKEN}`,
      Accept: 'application/vnd.github+json',
      'X-GitHub-Api-Version': '2022-11-28',
      'User-Agent': 'grid-mix-live-cron',
    },
    body: JSON.stringify({ ref: 'main' }),
  });
  if (r.status !== 204) throw new Error(`${workflow}: GitHub answered ${r.status} ${await r.text()}`);
  console.log(`started ${workflow}`);
}

export default {
  async scheduled(event, env) {
    await dispatch(env, event.cron === env.WEEKLY_CRON ? 'weekly.yml' : 'recent.yml');
  },
};
