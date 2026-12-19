# Search Quality Evaluation

## What this is

A proper labelled query set is a fixed list of realistic searches paired with
human judgments about which crawled pages answer each search. With a large
Wikipedia corpus, manually creating all of those judgments is too much work for
an initial baseline.

Instead, this project starts with an **automated known-article check**. It
samples articles, makes a short query from each article's lead text, and records
that article as one known relevant result. It measures whether search can find
that article. This is a quick, repeatable retrieval check, not a complete measure
of whether results satisfy real users.

## Generate and run the automated check

First make sure MySQL contains the crawled pages, the index is built, and the
search API is running. Then, from the repository root with the Python
environment activated, generate 30 queries:

```bash
python scripts/python/evaluate_search.py generate --sample-size 30
```

The command saves version 2 to `data/search-known-item-v2.json`. It samples in
stable URL-hash order, takes terms from article lead text, removes stopwords,
title terms, short table tokens, calendar/date pages, and disambiguation
boilerplate, and uses the indexer's tokenizer. The source article URL is
recorded as the known relevant page. The output is not overwritten unless
`--force` is supplied. Review a few generated queries for quality, then keep
the file unchanged while comparing ranking changes.

Run the saved queries against the local API:

```bash
python scripts/python/evaluate_search.py evaluate data/search-known-item-v2.json
```

Use `--top-k 10` (the default) to change the cutoff, or `--api-url` if the API
is running elsewhere. The report lists each known article's rank, then:

- **Hit@10**: fraction of queries whose known article appears in the first 10
  results.
- **MRR@10**: average reciprocal rank of the known article. Rank 1 contributes
  1, rank 2 contributes 1/2, and a page not in the first 10 contributes 0.

These are appropriate because the automatic set knows one expected page per
query; it does not know whether every other result is irrelevant.

## Why automate this way

- **Sample real crawled articles, rather than requiring knowledge of all
  Wikipedia:** article selection and expected URLs come directly from MySQL.
- **Use lead text but exclude title terms:** copying the title into the query
  would reward simple title matching. Lead terms provide a little less obvious
  known-item query while still giving us a source page we can identify
  automatically.
- **Use Hit@10 and MRR@10, not Precision@10 or nDCG@10:** those broader metrics
  require judgments for multiple relevant and irrelevant results. Here, other
  results are unjudged, not known irrelevant.
- **Do not use LLM-generated relevance labels:** they can make mistakes and
  would add cost without providing dependable ground truth.
- **Keep it local and simple:** the existing MySQL corpus and search API are
  enough; no external dataset, search service, or new dependency is required.

## First recorded run

The first 30-query run reported:

| Metric | Result |
| --- | ---: |
| Hit@10 | 0.967 |
| MRR@10 | 0.922 |

Version 1 is preserved at `data/search-known-item.json` with the original
results above. The filtered version 2 produced:

| Metric | Version 2 |
| --- | ---: |
| Hit@10 | 1.000 |
| MRR@10 | 1.000 |

Version 2 has different queries and excludes date/table and boilerplate
examples, so these numbers are not a like-for-like ranking improvement. Both
are results for generated known-article sets, not overall search quality.

## Limits and the later human-judged set

This automatic check is biased toward finding a page using terms taken from
that page. It can miss relevant alternative pages, and its queries are not
necessarily natural user questions. Treat it as a **known-item retrieval
smoke test**, not as a claim about overall relevance or user satisfaction. Keep
the saved dataset fixed; create a separate file for a cleaner generator version
so comparisons remain reproducible. Keep both versions fixed for future runs.

Later, if ranking changes need a stronger quality claim, make a small
human-judged set for perhaps 20-30 representative queries. Judge the top results
on a 0-3 usefulness scale, then report Precision@10 and nDCG@10. That is more
work, but it can evaluate multiple useful pages per query; exhaustive judgments
over Wikipedia are not required.
