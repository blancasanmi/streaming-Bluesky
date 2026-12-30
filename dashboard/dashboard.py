"""
Live dashboard: reads the predictions from Postgres and refreshes itself.

Run:  streamlit run dashboard.py
"""

import html
import random
import textwrap
from pathlib import Path

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

from settings import DATABASE, TABLE

REFRESH = "15s"      # time between two updates

# Topic in the table -> name shown on the page. Topics not listed here ("other") are hidden
TOPICS = {"politics": "Politics", "sports": "Sports", "pop_culture": "Pop culture",
          "tech": "Tech"}
# Each topic keeps the same color in every chart
COLORS = {"Politics": "#257de0", "Sports": "#f47230", "Pop culture": "#00b894",
          "Tech": "#f2a600"}
# Hours shown -> size of one step in the line chart
STEPS = {1: "1min", 6: "10min", 24: "1h"}
# Very common words, never shown as trending
STOP_WORDS = set("""
    about after again against also always another around back because been before being best
    better both came cannot come comes could does doesn't doing don't done down each else even
    ever every everyone everything from getting give goes going gonna good great have haven't
    having here here's into isn't it's just keep know last less like literally little long look
    looking made make makes making many maybe more most much must need never next nothing once
    only other over part people please pretty probably read really right said same says see
    should since some someone something still such sure take than that that's their them then
    there there's these they they're thing things think this those through time today told too
    under until upon very wait want wants wasn't well went were we're what what's when where
    which while who's will with without won't work would yeah year years yes you're your
    you've i've didn't can't they've anything actually already anyone away able using used
    guys feel find first full getting gets left let's live love might news show shows start
""".split())


@st.cache_resource      # connect once, not at every refresh
def get_engine():
    return create_engine(DATABASE)


def load_predictions(hours):
    """Read the posts of the last hours from Postgres."""
    query = text(f"""
        SELECT * FROM {TABLE}
        WHERE event_time > (now() AT TIME ZONE 'UTC') - make_interval(hours => :hours)
          AND topic <> 'other'
    """)
    df = pd.read_sql(query, get_engine(), params={"hours": hours})
    df["topic"] = df["topic"].map(TOPICS)
    df = df.dropna(subset="topic")      # a topic that is not in TOPICS became empty: remove it
    df["text"] = df["text"].replace("", "(no text: image, video or link)")
    # at://<user>/app.bsky.feed.post/<id>  ->  a link we can click
    parts = df["post_uri"].str.split("/")
    df["link"] = "https://bsky.app/profile/" + parts.str[2] + "/post/" + parts.str[4]
    return df


def card(topic, pick):
    """The HTML of one top pick card. Its style is in style.css."""
    if pick.empty:
        content = '<div class="post">No standout post</div>'
    else:
        best = pick.iloc[0]
        # escape: a post that contains HTML is shown as text, never run
        post = html.escape(textwrap.shorten(best["text"], 130, placeholder="..."))
        share = min(100 * best["likes_30min"] / best["likes_predicted"], 100)
        content = f"""
            <div class="post">{post}</div>
            <div class="number">{best["likes_predicted"]:,.0f}</div>
            <div class="small">likes predicted at 6 h</div>
            <div class="bar"><div style="width:{share:.0f}%"></div></div>
            <div class="small">{best["likes_30min"]:,} at 30 min ·
                <a href="{html.escape(best["link"])}" target="_blank">Open</a></div>"""
    return f'<div class="card" style="--color:{COLORS[topic]}"><div class="topic">{topic}</div>{content}</div>'


def search_for(word):
    """Put a word in the search box."""
    st.session_state.search = word


def trending_words(seen):
    """The words that appear in the most posts, for each topic. A click searches the word."""
    text = seen["text"].str.lower().str.replace("’", "'").str.replace(r"\S+\.\S+", "", regex=True)
    # One row per word. set = a word repeated in the same post counts once
    words = text.str.findall(r"[a-z][a-z']{3,}").map(set).explode().dropna()
    words = words[~words.isin(STOP_WORDS)]
    counts = words.groupby(seen["topic"]).value_counts()      # already sorted, biggest first

    for topic, column in zip(COLORS, st.columns(len(COLORS))):
        with column.container(gap=None):
            st.markdown(f"**{topic}**")
            if topic not in counts:
                st.caption("No words yet")
                continue
            for word, count in counts[topic].head(6).items():
                # st.rerun = run the whole page again, so that the search is used everywhere
                if st.button(f"{word} ({count})", key=f"{topic}-{word}", type="tertiary",
                             on_click=search_for, args=(word,)):
                    st.rerun()


@st.fragment(run_every=REFRESH)      # Streamlit runs only this function again, every 15 seconds
def live_page(hours, window, search):
    seen = load_predictions(hours)
    if seen.empty:
        st.info("No posts yet. Waiting for the pipeline...")
        return
    # Keep the posts that contain the searched word. An empty search keeps everything
    seen = seen[seen["text"].str.contains(search, case=False, regex=False)].copy()
    if seen.empty:
        st.info(f"No posts contain \"{search}\"")
        return
    seen["window"] = seen["event_time"].dt.floor(window)

    # Top pick = highest prediction per topic and window, only among the posts predicted popular
    popular = seen[seen["is_popular"]].sort_values("likes_predicted", ascending=False)
    picks = popular.drop_duplicates(["topic", "window"])

    st.caption(f"Last update {pd.Timestamp.now('UTC'):%H:%M:%S} UTC · refreshes every {REFRESH}")

    # --- TOP PICKS OF THE CURRENT WINDOW, side by side ---
    begin = seen["window"].max()
    end = begin + pd.Timedelta(window)
    st.subheader(f"Top picks so far, {begin:%H:%M} to {end:%H:%M}")

    current = picks[picks["window"] == begin]
    cards = [card(topic, current[current["topic"] == topic]) for topic in COLORS]
    st.html(f'<div class="cards">{"".join(cards)}</div>')

    # --- TRENDING WORDS ---
    with st.container(border=True, key="words"):
        st.markdown(f"**Trending words**, most used in the last {hours} h. Click one to search it")
        trending_words(seen)

    # --- CHARTS ---
    left, right = st.columns(2)
    with left.container(border=True, key="lines"):
        st.markdown(f"**Posts per {STEPS[hours]}**")
        step = seen["event_time"].dt.floor(STEPS[hours])
        # unstack = one column per topic, so the chart draws one line per topic
        volume = seen.groupby([step, "topic"]).size().unstack(fill_value=0)
        volume = volume.reindex(columns=list(COLORS), fill_value=0)
        # The first and last steps are not complete, so we leave them out
        volume = volume.iloc[1:-1]
        volume.index = volume.index.strftime("%H:%M")      # 13:47, not 01:47
        st.line_chart(volume, height=300, x_label="", y_label="Posts",
                      color=list(COLORS.values()))
    with right.container(border=True, key="bars"):
        st.markdown("**Posts per topic**")
        # A table with one column per topic, so each bar gets the color of its line
        totals = pd.crosstab(seen["topic"], seen["topic"])
        totals = totals.reindex(index=list(COLORS), columns=list(COLORS), fill_value=0)
        st.bar_chart(totals, height=300, horizontal=True, sort=False, x_label="",
                     y_label="Posts", color=list(COLORS.values()))

    # --- DETAILS: one tab per topic ---
    st.subheader("Explore by topic")
    columns = {
        "event_time": st.column_config.DatetimeColumn("Published", format="HH:mm"),
        "window": st.column_config.DatetimeColumn("Window start", format="HH:mm"),
        "text": st.column_config.TextColumn("Post", width="large"),
        "likes_30min": st.column_config.NumberColumn("Likes at 30 min", format="localized"),
        "likes_predicted": st.column_config.NumberColumn("Likes predicted", format="%.0f"),
        "link": st.column_config.LinkColumn("Link", display_text="Open"),
    }
    for topic, tab in zip(TOPICS.values(), st.tabs(list(TOPICS.values()))):
        with tab:
            st.markdown("**Top pick of each window**")
            st.dataframe(
                picks[picks["topic"] == topic].sort_values("window", ascending=False),
                column_order=["window", "text", "likes_30min", "likes_predicted", "link"],
                column_config=columns, hide_index=True,
            )
            st.markdown("**Best 200 posts**")
            st.dataframe(
                seen[seen["topic"] == topic].nlargest(200, "likes_predicted"),
                column_order=["event_time", "text", "likes_30min", "likes_predicted", "link"],
                column_config=columns, hide_index=True, height=300,
            )


def new_round():
    """Choose two random popular posts of the same topic, with clearly different predictions."""
    posts = load_predictions(24)
    posts = posts[posts["is_popular"] & ~posts["text"].str.startswith("(no text")]
    # Try the topics in a random order, until one has two posts we can compare
    for topic in random.sample(list(COLORS), len(COLORS)):
        in_topic = posts[posts["topic"] == topic]
        if in_topic.empty:
            continue
        first = in_topic.sample(1).iloc[0]
        likes, limit = in_topic["likes_predicted"], first["likes_predicted"]
        others = in_topic[(likes >= 2 * limit) | (likes <= limit / 2)]
        if not others.empty:
            # session_state keeps the two posts when Streamlit runs the script again
            st.session_state.pair = [first, others.sample(1).iloc[0]]
            st.session_state.choice = None
            return


def choose(number):
    """Save the player's choice and update the score."""
    a, b = st.session_state.pair
    model_choice = 0 if a["likes_predicted"] > b["likes_predicted"] else 1
    st.session_state.choice = number
    st.session_state.rounds += 1
    st.session_state.agreed += number == model_choice


@st.fragment      # no run_every: the two posts must not change while the player thinks
def game():
    st.subheader("Which post will get more likes?")
    st.caption("Choose one, then see what the model predicted.")
    if "pair" not in st.session_state:
        st.session_state.rounds = st.session_state.agreed = 0
        new_round()
    if "pair" not in st.session_state:
        st.info("Not enough popular posts yet. Come back in a few minutes.")
        return

    pair, choice = st.session_state.pair, st.session_state.choice
    best = max(post["likes_predicted"] for post in pair)
    for number, (post, column) in enumerate(zip(pair, st.columns(2))):
        with column.container(border=True, height="stretch", key=f"game{number}"):
            st.markdown(f"**{post['topic']}**")
            st.text(post["text"])
            if choice is None:
                st.button("This one", key=f"choose{number}", on_click=choose, args=(number,))
            else:
                st.metric("Likes predicted at 6 h", f"{post['likes_predicted']:,.0f}")
                st.caption(f"{post['likes_30min']:,} likes at 30 min · [Open]({post['link']})")
                if post["likes_predicted"] == best:
                    st.markdown(":material/smart_toy: The model's choice")
                if number == choice:
                    st.markdown(":material/person: Your choice")

    if choice is not None:
        st.markdown(f"You agreed with the model in **{st.session_state.agreed} of "
                    f"{st.session_state.rounds}** rounds.")
        st.button("Next round", on_click=new_round, type="primary")


st.set_page_config(page_title="Bluesky trends", page_icon=":material/monitoring:", layout="wide")
st.html(Path("style.css"))      # load our style
st.title("Bluesky trends")
with st.sidebar:
    st.header("Controls")
    search = st.text_input("Search in posts", key="search", placeholder="Cuba")
    hours = st.selectbox("Show the last", list(STEPS), format_func=lambda h: f"{h} h")
    window = st.selectbox("Top pick window", ["5min", "1h", "6h"])     # 6h = the final version

live_tab, game_tab = st.tabs(["Live", "Beat the model"])
with live_tab:
    live_page(hours, window, search)
with game_tab:
    game()