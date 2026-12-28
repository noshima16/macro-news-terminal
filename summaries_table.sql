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
