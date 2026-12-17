"""MapReduce word count - a GUI over the real streaming job.

The stages below are not a reimplementation: they run hadoop/mapper.py and
hadoop/reducer.py as separate processes, the same files the Hadoop Streaming
command uses. The only thing this app adds is the shuffle between them, which is
what Hadoop does for you on a cluster.
"""
from __future__ import annotations

import hashlib
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parent
MAPPER = ROOT / "hadoop" / "mapper.py"
REDUCER = ROOT / "hadoop" / "reducer.py"
BOOKS = ROOT / "data" / "books"

st.set_page_config(page_title="MapReduce word count", page_icon="🗂️", layout="wide")

st.markdown(
    """
    <style>
      [data-testid="stMain"] h1, [data-testid="stMain"] h2, [data-testid="stMain"] h3 {
        color: #1b2733; letter-spacing: -0.01em;
      }
      [data-testid="stMain"] p, [data-testid="stMain"] li { color: #33414f; }
      .block-container { padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1250px; }
      .hero-sub { color: #55657a; font-size: 1.02rem; max-width: 60rem; margin-top: -0.4rem; }
      .note { color: #6b7a8c; font-size: 0.86rem; line-height: 1.45; }
      .card {
        background: #f7f9fc; border: 1px solid #e3e9f1; border-radius: 14px;
        padding: 1rem 1.1rem; height: 100%;
      }
      .card .label { color: #6b7a8c; font-size: 0.74rem; letter-spacing: 0.09em; text-transform: uppercase; }
      .card .value { color: #1b2733; font-size: 1.85rem; font-weight: 600; line-height: 1.25; }
      .card .foot { color: #6b7a8c; font-size: 0.82rem; }
      .step {
        background: #ffffff; border: 1px solid #e3e9f1; border-left: 3px solid #2f7dd1;
        border-radius: 10px; padding: 0.85rem 1rem;
      }
      .step .n { color: #2f7dd1; font-size: 0.74rem; letter-spacing: 0.1em; text-transform: uppercase; }
      .step .t { color: #1b2733; font-size: 1.02rem; font-weight: 600; margin: 0.15rem 0 0.25rem 0; }
      .step .d { color: #55657a; font-size: 0.84rem; line-height: 1.4; }
      .step .m { color: #1b2733; font-size: 0.95rem; margin-top: 0.35rem; }
      .step .m b { color: #2f7dd1; }
      hr { border-color: #e3e9f1; }
    </style>
    """,
    unsafe_allow_html=True,
)


def size_text(n: int) -> str:
    """Bytes in the unit that reads best: KB below a tenth of a megabyte."""
    return f"{n / 1e6:.2f} MB" if n >= 100_000 else f"{n / 1000:.1f} KB"


def plural(n: int, word: str) -> str:
    return f"{n:,} {word}" if n == 1 else f"{n:,} {word}s"


def run_job(splits: list[tuple[str, bytes]]) -> dict:
    """Run the same mapper and reducer the Hadoop job runs, with the shuffle between."""
    started_all = time.perf_counter()

    map_started = time.perf_counter()
    mapped: list[bytes] = []
    per_split = []
    for name, data in splits:
        t0 = time.perf_counter()
        out = subprocess.run(
            [sys.executable, str(MAPPER)], input=data, stdout=subprocess.PIPE, check=True
        ).stdout
        per_split.append({"split": name, "bytes": len(data), "pairs": len(out.splitlines()),
                          "seconds": round(time.perf_counter() - t0, 3)})
        mapped.append(out)
    map_seconds = time.perf_counter() - map_started

    shuffle_started = time.perf_counter()
    pairs = b"".join(mapped).decode(errors="replace").splitlines()
    pairs.sort()
    shuffle_seconds = time.perf_counter() - shuffle_started

    reduce_started = time.perf_counter()
    reduced = subprocess.run(
        [sys.executable, str(REDUCER)], input=("\n".join(pairs) + "\n").encode(),
        stdout=subprocess.PIPE, check=True,
    ).stdout
    reduce_seconds = time.perf_counter() - reduce_started

    rows = [line.split("\t") for line in reduced.decode().splitlines() if "\t" in line]
    counts = pd.DataFrame(rows, columns=["word", "count"])
    counts["count"] = counts["count"].astype(int)
    counts = counts.sort_values("count", ascending=False, ignore_index=True)

    return {
        "splits": per_split,
        "map_seconds": map_seconds,
        "shuffle_seconds": shuffle_seconds,
        "reduce_seconds": reduce_seconds,
        "total_seconds": time.perf_counter() - started_all,
        "pairs": len(pairs),
        "distinct": len(counts),
        "input_bytes": sum(len(d) for _, d in splits),
        "counts": counts,
        "tsv": reduced.decode(),
    }


@st.cache_data(show_spinner=False)
def cached_job(fingerprint: str, splits: list[tuple[str, bytes]]) -> dict:
    return run_job(splits)


st.title("MapReduce word count")
st.markdown(
    '<p class="hero-sub">A word count written the way Hadoop runs one: a mapper that reads one split '
    'and emits <code>word&#92;t1</code>, a shuffle that sorts by key, and a reducer that adds up each '
    'word because it only ever sees one key at a time. The stages below are the real '
    '<code>hadoop/mapper.py</code> and <code>hadoop/reducer.py</code> from this repo, run as processes.</p>',
    unsafe_allow_html=True,
)

with st.sidebar:
    st.subheader("Input")
    source = st.radio("Where should the job read from?", ["Bundled books", "Upload .txt files"],
                      help="Both options feed the same mapper and reducer.")
    splits: list[tuple[str, bytes]] = []
    if source == "Bundled books":
        books = sorted(BOOKS.glob("*.txt"))
        st.markdown(
            f'<p class="note">Five public-domain books, '
            f'{size_text(sum(b.stat().st_size for b in books))} total. One book is one split.</p>',
            unsafe_allow_html=True)
        splits = [(b.name, b.read_bytes()) for b in books]
    else:
        uploads = st.file_uploader("Upload one or more .txt files", type=["txt"], accept_multiple_files=True)
        if uploads:
            splits = [(u.name, u.getvalue()) for u in uploads]
            st.markdown(f'<p class="note">{plural(len(splits), "file")}, '
                        f'{size_text(sum(len(d) for _, d in splits))}.</p>', unsafe_allow_html=True)
        else:
            st.markdown('<p class="note">Nothing uploaded yet. The job will not run until there is input.</p>',
                        unsafe_allow_html=True)
    st.divider()
    st.markdown('<p class="note">The mapper emits <code>word&#92;t1</code> per word, the reducer sums the '
                "sorted records, and the output below is the reducer's real stdout.</p>", unsafe_allow_html=True)

if not splits:
    st.info("Upload at least one .txt file to run the job.")
    st.stop()

fingerprint = hashlib.sha1(
    "|".join(f"{n}:{len(d)}:{hashlib.sha1(d).hexdigest()}" for n, d in splits).encode()
).hexdigest()
with st.spinner("Running the mapper, the shuffle and the reducer..."):
    result = cached_job(fingerprint, splits)

counts = result["counts"]

headline = st.columns(4)
for col, (label, value, foot) in zip(headline, [
    ("Splits", f"{len(result['splits']):,}", f"{size_text(result['input_bytes'])} of text"),
    ("Emitted pairs", f"{result['pairs']:,}", "one per word occurrence"),
    ("Distinct words", f"{result['distinct']:,}", "after the shuffle"),
    ("Total time", f"{result['total_seconds']:.3f} s", "all three stages"),
]):
    with col:
        st.markdown(f'<div class="card"><div class="label">{label}</div>'
                    f'<div class="value">{value}</div><div class="foot">{foot}</div></div>',
                    unsafe_allow_html=True)

st.write("")
st.subheader("The pipeline, stage by stage")
steps = st.columns(4)
stage_info = [
    ("Step 1", "Split", "Each file is one split and goes to its own mapper task, so five books are five maps.",
     f"<b>{plural(len(result['splits']), 'split')}</b>"),
    ("Step 2", "Map", "Every mapper reads its split from stdin and writes one record per word.",
     f"<b>{result['pairs']:,}</b> pairs in {result['map_seconds']:.3f} s"),
    ("Step 3", "Shuffle and sort", "All mapper output is sorted by key and merged, so equal words arrive together.",
     f"<b>{result['distinct']:,}</b> keys in {result['shuffle_seconds']:.3f} s"),
    ("Step 4", "Reduce", "The reducer walks the sorted stream and adds counts for the current key only.",
     f"<b>{result['distinct']:,}</b> words in {result['reduce_seconds']:.3f} s"),
]
for col, (n, title, desc, metric) in zip(steps, stage_info):
    with col:
        st.markdown(f'<div class="step"><div class="n">{n}</div><div class="t">{title}</div>'
                    f'<div class="d">{desc}</div><div class="m">{metric}</div></div>',
                    unsafe_allow_html=True)

st.write("")
left, right = st.columns([1.35, 1])
with left:
    st.subheader("Most frequent words")
    top_n = st.slider("How many words to chart", 5, 30, 15, key="topn")
    top = counts.head(top_n).iloc[::-1]
    fig = px.bar(top, x="count", y="word", orientation="h", text="count",
                 color_discrete_sequence=["#2f7dd1"])
    fig.update_traces(textposition="outside", cliponaxis=False)
    fig.update_layout(
        height=120 + 26 * top_n, margin=dict(l=10, r=30, t=10, b=10),
        plot_bgcolor="white", paper_bgcolor="white",
        xaxis=dict(title="occurrences", gridcolor="#eef2f7", zeroline=False),
        yaxis=dict(title=""), font=dict(color="#33414f", size=13), showlegend=False,
    )
    st.plotly_chart(fig, use_container_width=True)
    st.markdown('<p class="note">Function words dominate any English word count, which is why a real '
                "analysis filters stop words before it says anything about the text.</p>", unsafe_allow_html=True)
with right:
    st.subheader("The plain table")
    st.dataframe(counts.head(20), hide_index=True, use_container_width=True, height=520)
    st.markdown(f'<p class="note">Top 20 of {result["distinct"]:,} words, straight from the reducer.</p>',
                unsafe_allow_html=True)

st.write("")
st.subheader("Take the output with you")
dl_left, dl_right = st.columns([1, 1.2])
with dl_left:
    st.download_button("Download wordcount.tsv", result["tsv"].encode(),
                       file_name="wordcount.tsv", mime="text/tab-separated-values",
                       use_container_width=True)
with dl_right:
    st.markdown(f'<p class="note">One line per word: <code>word&#92;tcount</code>. '
                f'{result["distinct"]:,} lines, exactly what the reducer printed.</p>', unsafe_allow_html=True)

with st.expander("Per-split detail"):
    st.dataframe(pd.DataFrame(result["splits"]), hide_index=True, use_container_width=True)

st.divider()
two = st.columns(2)
with two[0]:
    st.subheader("What a split is")
    st.markdown(
        "Hadoop does not hand a file to a mapper, it hands a split. By default one split is one file, "
        "which is why the five books above produce five map tasks with five separate outputs. A split "
        "is the unit of parallel work: more splits means more mappers running at the same time, and a "
        "split that fails is the only thing that has to run again. Each mapper reads its split from "
        "stdin, so it never holds more than one line in memory and a split can be larger than the RAM "
        "on one machine."
    )
with two[1]:
    st.subheader("Why the reducer sees one key at a time")
    st.markdown(
        "The shuffle sorts every mapper's output by key and merges those sorted runs before the reducer "
        "reads a single record. So all the `the` records arrive together, then all the "
        "`then` records, and never again `the`. That ordering is the whole trick: "
        "the reducer only keeps the current word and a running total, and writes the total when the key "
        "changes. No dictionary of all words, so its memory does not grow with the vocabulary - which is "
        "what lets it work on a vocabulary larger than memory."
    )
st.markdown('<p class="note">Timings are from this machine, not a cluster. The mapper and reducer are the '
            "Hadoop Streaming contract; the README carries the <code>hadoop jar</code> command that runs "
            "them on Hadoop.</p>", unsafe_allow_html=True)
