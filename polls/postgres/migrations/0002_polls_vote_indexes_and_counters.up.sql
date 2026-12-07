-- Indexes for per-voter lookups on poll_votes and maintained vote/voter counters
-- on poll_options and poll_questions so reads never scan poll_votes for totals.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS poll_votes_question_visitor_idx
    ON {{schema}}.poll_votes (scope, question_id, visitor_hash)
    WHERE visitor_hash IS NOT NULL;

CREATE INDEX IF NOT EXISTS poll_votes_question_user_idx
    ON {{schema}}.poll_votes (scope, question_id, user_id)
    WHERE user_id IS NOT NULL;

ALTER TABLE {{schema}}.poll_questions
    ADD COLUMN IF NOT EXISTS total_voters bigint NOT NULL DEFAULT 0 CHECK (total_voters >= 0);

ALTER TABLE {{schema}}.poll_options
    ADD COLUMN IF NOT EXISTS vote_count bigint NOT NULL DEFAULT 0 CHECK (vote_count >= 0);

LOCK TABLE {{schema}}.poll_votes IN SHARE MODE;

UPDATE {{schema}}.poll_options o
SET vote_count = v.cnt
FROM (
    SELECT scope, option_id, count(*)::bigint AS cnt
    FROM {{schema}}.poll_votes
    GROUP BY scope, option_id
) v
WHERE o.scope = v.scope AND o.id = v.option_id;

UPDATE {{schema}}.poll_questions q
SET total_voters = v.voters
FROM (
    SELECT scope, question_id, (count(DISTINCT user_id) + count(DISTINCT visitor_hash))::bigint AS voters
    FROM {{schema}}.poll_votes
    GROUP BY scope, question_id
) v
WHERE q.scope = v.scope AND q.id = v.question_id;
