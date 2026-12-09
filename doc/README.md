# News Search

A news search engine: it collects articles from RSS feeds, understands a
query by keyword and by meaning, and ranks results by relevance and
freshness.

- One Go binary, three subcommands: `ingest`, `serve`, `eval`.
- One Postgres database with pgvector. No other component.
- 74 feeds from 45 publishers, polled every 2 minutes.

## Run it

Needs Go, Docker, [just](https://github.com/casey/just) and a
[Voyage](https://www.voyageai.com) API key.

```bash
cp .env.example .env   # then set VOYAGE_API_KEY
just db                # start Postgres
just ingest            # poll the feeds, keep it running
just serve             # http://localhost:8080
```

- Search page: `http://localhost:8080`
- JSON API: `http://localhost:8080/search?q=interest+rates&limit=10`
- `just eval` scores the search on a frozen corpus (see
  [Evaluation](#evaluation)). It needs Postgres and the Voyage key, and
  no other key: the judge's grades are stored in the repo.
- `just eval_judge` asks the judge for new grades, after adding a query or
  capturing a new corpus. Only this one needs a
  [Jev](https://docs.typesafe.ai/api) key, `JEV_API_KEY` in `.env`.
- `just test` runs gofmt, vet and the unit tests (under 3 seconds).

## Architecture

- **`ingest`** is one loop: download the feeds, drop the articles already
  stored, embed the new ones, insert them.
- **`serve`** answers a query from the same table.
- **One table, `articles`**: title, summary, publisher, date, a keyword
  index (`tsvector`) and an embedding (`vector(1024)`).
- The two processes share nothing but the database.

### Life of a query

1. The keyword search and the query's embedding run in parallel.
2. The vector search returns the 50 closest articles, plus the keyword
   matches, so every candidate has both scores.
3. Each candidate gets a score from relevance and freshness.
4. Candidates that aren't close enough to the query are dropped.
5. Articles telling the same story are folded under one result.

## Decisions

Each one says what it does, why, and what was left out.

### Ingest

**Feeds only, no page download**

- An article is its feed's title and description, capped at 1,000
  characters.
- Why: feeds are made to be read by programs, and they are enough to
  search headlines. Downloading pages brings extraction, paywalls and
  heavier politeness rules.
- Left out: full-text indexing.

**One loop, no queue**

- Download, embed and insert happen in one pass, in batches of 128.
- A batch that fails stores nothing, so its articles are still new at the
  next pass, 2 minutes later. That is the retry.
- Left out: a queue between download and embedding. It would let keyword
  search keep working while Voyage is down.

**Canonical URLs**

- The URL is the article's identity. Host lowercased, fragment and
  tracking parameters dropped (`utm_*`, `fbclid`, ...).
- Why: the same article appeared twice when its URL differed only by
  tracking parameters.

**A polite client**

- Obeys `robots.txt`. A 4xx means no rule; a 5xx blocks the host until it
  can be read again (RFC 9309).
- Sends back `ETag` and `Last-Modified`: 34 of the 74 feeds then answer
  "not modified".
- At most 2 requests at once per host.
- A failing feed waits 4 minutes, doubled per failure, up to 1 hour.
  `Retry-After` is honored.
- Left out: per-feed poll intervals. Every feed is polled every 2
  minutes.

### Search

**Keyword and meaning, both**

- Keyword: Postgres full-text search, title weighted above summary.
- Meaning: Voyage embeddings (`voyage-4-lite`), cosine similarity,
  HNSW index.
- Why both: keywords are exact on names (`Declan Rice`), meaning finds
  paraphrases (`hackers hit a supermarket chain`).

**Merged on scores, not on ranks**

- `relevance = 0.5 × semantic + 0.5 × keyword`
- Why not rank fusion (RRF): ranks hide how good a match is. The 50th
  closest article of a query with no answer still has a rank.
- Cost: the two scores aren't on the same scale. The keyword score is
  divided by the query's best one.

**Freshness**

- `freshness = 0.5 ^ (age / 12 h)`: 1 when published, halved every 12
  hours.
- `score = 0.7 × relevance + 0.3 × freshness`
- Why a decay and not a cutoff: an old article stays findable, it only
  ranks lower.

### What is shown

**The bar for a result without a keyword match**

- An article matching the keywords is always a result.
- One that doesn't must pass three checks:
  - the corpus covers the query: some article matches the keywords, or
    the closest one scores at least 0.55;
  - it scores at least 75% of the query's closest article;
  - and at least 0.35.
- Why not one fixed number: similarity isn't on the same scale for every
  query. A paraphrase's best article can be at 0.45, a named event's at
  0.75.
- Measured: bad results per first page 1.1 to 0.3. Queries with no answer
  returning nothing: 7 to 15 of 15.
- Cost: a paraphrase whose closest article is under 0.55 returns nothing
  (1 of 6 in eval).

**Story grouping**

- Two articles at least 0.85 similar tell the same story. The
  lower-scored one is folded under the other as "Also covered by".
- Done at query time, on the candidates only.
- Why grouping and not diversification (MMR): a reader searching a team
  after a big win wants that story first, with its coverage, not a spread
  of unrelated topics.
- Measured: repeats per first page 2.1 to 0.7.

### Robustness

**Cache of query embeddings**

- The last 1,000 queries, least recently used out first.
- No expiry: an embedding never changes.
- Why: a repeated query saves the Voyage call (about 250 ms), and still
  gets a full search while Voyage is down.

**Keyword-only fallback**

- If Voyage fails or takes more than 1.5 seconds, the search goes on with
  keyword matches alone.
- The answer says so: `"degraded": true`, and a notice on the page.
- Measured: ranking quality (nDCG, see [Evaluation](#evaluation)) 0.737
  to 0.578 in that mode. Queries naming things still
  work; paraphrases return nothing.

**Spelling correction**

- Only when a query matches no keyword.
- A word of 5 letters or more that no article contains is replaced by the
  closest word the corpus does contain: 1 letter away, 2 for words of 8
  letters or more. On a tie, the most frequent word wins.
- Why the corpus: there is no query log to learn from. The articles' own
  words say what `wenbanyama` was meant to be.
- The answer says so, and `exact=1` searches the query as typed.

## Evaluation

There are no users, so nothing says whether a change made the search
better. Eval is the stand-in.

**How it works**

- **A frozen corpus**: the 74 feeds captured once (2,444 articles),
  searched as of the capture time. Without it, a score would depend on
  the news of the day.
- **52 queries**, written by hand, in types: breaking, ongoing,
  background, paraphrase, name, broad, typo, and 15 with no answer in the
  corpus.
- **A judge**: [Jev](https://docs.typesafe.ai/api) grades each candidate
  article from 0 (irrelevant) to 3 (highly relevant), 2,421 grades. It
  also says whether two articles tell the same story, 2,866 pairs.
- Grades are stored in the repo. `just eval` needs no judge; `just
  eval_judge` only asks for what is missing.

**What it measures**

The main one is **nDCG@10**: normalized discounted cumulative gain, over
the first 10 results. It is a score from 0 to 1, and the name says how it
is built:

- **Gain**: each result brings its grade, 0 to 3.
- **Cumulative**: the grades of the page are added up.
- **Discounted**: a result counts for less the lower it ranks. A good
  article at rank 1 is worth more than the same article at rank 8.
- **Normalized**: the total is divided by the total of the best possible
  first page, built from the graded articles. 1 means the page is that
  best one.

One adjustment for news: a result telling a story already shown above
brings 0, and the best page holds each story once.

| Metric | Meaning |
|---|---|
| nDCG@10 | Are the best articles at the top of the first page? |
| bad@10 | Results graded bad on the first page. |
| good missed | Good articles the search doesn't return at all. |
| repeats | Results telling a story a result above already told. |
| wrongly folded | Folded articles the judge says are a different story. |
| no-answer | Queries with no answer that return nothing. |

**Where it stands**

| | Value |
|---|---|
| nDCG@10 | 0.737 |
| bad@10 | 0.3 |
| good missed | 17 of 666 |
| repeats per first page | 0.7 |
| wrongly folded | 29 of 114 |
| no-answer queries returning nothing | 15 of 15 |
| typo queries corrected | 6 of 6 |

By type, nDCG@10 goes from 0.899 (broad) to 0.537 (paraphrase).

**What it changed**

- The 0.4 threshold was picked from six queries. Eval showed no single
  number could work, and tested its replacement before it was written.
- Story grouping first lowered nDCG. The metric was wrong: it rewarded
  repeating a story. Fixed, grouping scores 0.771 against 0.713 without.

**What it can't tell**

- The judge is a model, not a reader. Its grades are a stand-in.
- The parameters were tuned on these 52 queries. They may fit them better
  than they fit real ones.
- nDCG only rewards: removing a bad result never raises it. bad@10 is
  there for that.
- One corpus, one day of news.

## What's left

Per stage: what is weak today, then what I'd do next.

### 1. Ingest

Known limits:

- Only the title and the feed's description are indexed, not the article.
- A revised headline is ignored: an article is stored once, by URL.
- The same text under two URLs is stored twice. Story grouping hides it at
  query time.
- Every feed is polled every 2 minutes, whether it publishes hourly or
  weekly. About half the feeds don't support "not modified" answers and
  are downloaded in full each time.
- One feed (IGN) answers a bot-check page: no article from it.

Next:

- Download article pages for the full text, with crawl delays per host.
- A poll frequency per source, from how often it publishes: every minute
  for a wire service, hourly for a weekly magazine.
- Read publishers' home pages, not only their feeds: where an article
  sits on the page says how important the publisher finds it, a ranking
  signal a feed doesn't carry.
- Update an article whose title or summary changed.

### 2. Search

Known limits:

- A paraphrase whose closest article scores under 0.55 returns nothing
  (1 of 6 in eval).
- Keyword search needs every word of the query. `central bank raises
  borrowing costs` matches no article by keyword.
- A typo that also exists in the corpus isn't corrected: `ukriane` is in
  one article, `ukraine` in 41.
- Two swapped letters count as two edits.
- A corrected search takes about 1 second: it embeds the typed query,
  then the corrected one.
- English only.

Next:

- Partial keyword matches, rare words counting more.
- Correct a rare word when a much more frequent one is close.
- Understand more of the query: a date ("yesterday"), a publisher, a
  place.

### 3. Ranking

Known limits:

- The weights (0.5 / 0.5 and 0.7 / 0.3) and the 12-hour half-life were
  set by hand. Eval hasn't tuned them yet.
- Freshness can lift a weak fresh match above a strong older one.
- A query's best keyword match always scores 1, however weak.
- Every publisher weighs the same.

Next:

- Tune the weights and the half-life on eval.
- Freshness that adapts to the query: steep for breaking news, flat for
  background topics.
- Publisher authority, and how many publishers cover a story, as signals.

### 4. What is shown

Known limits:

- 29 of 114 folded articles are judged a different story. Long-running
  stories with several developments get merged.
- Repeats between 0.79 and 0.85 similarity are missed: 0.7 per first
  page remain.
- The 0.85 cutoff was picked from samples, not tuned on eval.
- Grouping only sees a query's candidates, and is redone at every search.
- A broad query (`AI`) isn't spread across subtopics.

Next:

- Tune the cutoff on eval, which already measures both errors.
- Cluster stories at ingest, with a stored story id.
- Spread a broad query's results across subtopics and publishers.

### 5. Evaluation

Known limits:

- One corpus, one day of news, 52 queries.
- The parameters were tuned on those same queries.
- nDCG doesn't penalize a bad result.
- Two runs are compared by eye.
- The judge's "same story" answers aren't clear-cut: many fall near the
  0.5 line.

Next:

- A second corpus, and queries held back from tuning.
- Compare a run against a saved baseline, on every change.
- A judge comparing two result pages side by side.

### 6. Production readiness

What it would take to run this for real.

**Decompose the stages**

- Today ingest is one loop: download, embed, insert.
- Split it into stages with a messaging layer between them, so each
  scales and fails on its own.
- A Voyage outage would then delay only the meaning-based side: an
  article could be searchable by keyword first.

**Scale ingest**

- Today: one process, per-feed state in memory.
- Several workers sharing the feeds, with their state stored.
- The vocabulary updated as articles arrive, not rebuilt in full.

**Scale search**

- Today: one process, one table, an in-memory cache.
- Several instances behind a shared cache.
- A circuit breaker on Voyage: during an outage, every uncached query
  waits the 1.5-second budget before falling back.
- An index limited to a recent time window: most news searches are about
  recent articles.

**Observability**

- Today: log lines.
- Metrics per stage: articles per pass, delay from published to
  searchable, search latency, share of degraded and corrected searches,
  share of searches with no result.
- Dashboards, and alerts on a feed failing or gone quiet (logged today).

**Reliability**

- Retries with backoff per article, not only per feed.
- A load test, to find the limits before users do.

**Data**

- Today: the schema is applied at start-up, and nothing is ever deleted.
- Versioned migrations, backups, and a retention policy for old articles.

**API**

- Rate limiting.
- Pagination: a search returns at most 50 results today.

**Quality in production**

- Eval on every change, against a saved baseline.
- Then real signals in place of the judge: clicks, and queries typed
  again differently.
