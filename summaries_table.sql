-- Article summaries, kept so a restart doesn't spend the AI quota again.
-- Only the server (secret key) can use this table: row security is on, with no policies.
create table if not exists public.story_summaries (
  url        text primary key,
  summary    text not null,
  created_at timestamptz not null default now()
);
alter table public.story_summaries enable row level security;
revoke all on public.story_summaries from anon, authenticated;
grant select, insert, update on public.story_summaries to service_role;

-- AI scores, digests and today's AI budget, as one row.
create table if not exists public.app_state (
  key   text primary key,
  value jsonb not null
);
alter table public.app_state enable row level security;
revoke all on public.app_state from anon, authenticated;
grant select, insert, update on public.app_state to service_role;
