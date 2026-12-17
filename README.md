# MapReduce word count — Hadoop Streaming

**Name:** Jack Ashraf
**Student ID:** 231006166

**Live app:** https://mapreduce-wordcount.streamlit.app/ — pick the five bundled books or upload your own `.txt` files, watch the map, shuffle and reduce stages run with their counts and timings, and download the reducer's output.

[![The MapReduce word count app](app-screenshot.png)](https://mapreduce-wordcount.streamlit.app/)

A word-count job written the way Hadoop actually runs one: a mapper that reads
one split from stdin and writes `word<TAB>1`, and a reducer that reads the
shuffled records already sorted by word and writes `word<TAB>total`. The same
two files run under Hadoop Streaming, and through the app or `run_local.py` on a
laptop with no Hadoop installed.

## Run the app locally

```bash
pip install -r requirements.txt
streamlit run streamlit_app.py
```

The app is a GUI over the same scripts, not a second implementation: it starts
`hadoop/mapper.py` and `hadoop/reducer.py` as real processes and does the
shuffle between them.

## What MapReduce does here

1. **Split.** Hadoop cuts the input into splits, one per file by default. Each
   split is handed to one mapper task, which is why five books give five maps.
2. **Map.** `hadoop/mapper.py` reads lines from stdin and emits one record per
   word: `pride<TAB>1`. It holds nothing in memory between lines, so a mapper
   can walk a split bigger than the RAM on one machine.
3. **Shuffle and sort.** Hadoop sorts every mapper's output by key and merges
   those sorted runs, so all records for one word reach the same reducer,
   together and in order. This is the step people forget, and it is the reason
   the reducer can be a single pass with two variables.
4. **Reduce.** `hadoop/reducer.py` keeps `current` word and `total` count. When
   the key changes it writes the finished word and starts again. No dictionary
   of all words, so memory does not grow with the vocabulary.

## Layout

```
streamlit_app.py        the app: runs the two scripts, shows the stages, offers the output
hadoop/mapper.py        map stage, stdin -> stdout, one record per word
hadoop/reducer.py       reduce stage, sorted stdin -> stdout, one line per word
run_local.py            command-line runner: one mapper per file, sorts, then one reducer
requirements.txt        what the app needs (streamlit, pandas, plotly)
.streamlit/config.toml  the app's theme
app-screenshot.png      the picture above
data/books/             five public-domain books, 3.77 MB total, the default input
results/wordcount.tsv   the job's output for those books, 24,251 lines
results/timings.json    the timings quoted below
```

The earlier small exercise is still in the repo, untouched: `mapreduce.py`
(threaded mappers, two reducers, hash partitioning), `gui.py`, `run_gui.bat`,
`MapReduce_Discussion.ipynb`, and the five 350-byte books in
`datasets/text-files/` with their `expected_word_count.txt`.

## Run it with Hadoop

```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
  -files hadoop/mapper.py,hadoop/reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input data/books \
  -output output/wordcount
```

The result is one `part-00000` file per reducer inside `output/wordcount`.

## Run it without Hadoop

```bash
python3 run_local.py            # data/books -> results/
python3 run_local.py mydata out # any folder of .txt files
```

`run_local.py` starts one mapper process per file, concatenates their output,
sorts it by key, and pipes that into one reducer process. That is the shuffle
Hadoop performs, written out in Python, so the local run exercises the exact
scripts the cluster would run. It prints the time for each stage.

## Results

5 splits, 3.77 MB, 670,409 emitted pairs, 24,251 distinct words:

| Stage | Time |
|---|---|
| map (5 processes) | 0.220 s |
| shuffle + sort | 0.149 s |
| reduce | 0.154 s |
| **total** | **0.570 s** |

Most frequent words:

| Word | Count |
|---|---|
| the | 37,276 |
| and | 21,274 |
| of | 19,913 |
| to | 17,443 |
| a | 13,830 |
| i | 12,127 |
| in | 11,736 |

What the numbers mean: 3.77 MB of text produced 670,409 word records, which the
shuffle collapsed to 24,251 distinct words. The top of the list is function
words, as expected for English prose — they say nothing about the books, which
is why stop-word filtering exists in a real analysis. Map is the largest share
of the time because it touches every byte; reduce is smaller because it touches
670,409 records that are already sorted, and it keeps only two variables.

These timings are from the local runner on one machine, not from a cluster. The
mapper and reducer are the Hadoop Streaming contract, and the command above is
what runs them on a cluster; the local numbers show the shape of the work (map
dominates, shuffle and reduce are cheaper), not Hadoop's speed. The app runs on
the same machine type, so its numbers are of the same kind.

## Note on the original sample

One honest note carried over from the earlier version: the supplied
`expected_word_count.txt` does not match its five books. The books contain 235
words and 182 unique words, while the reference totals 225, and `data` and
`analysis` disagree with it. The reference file is preserved unchanged.
