# /// script
# requires-python = "==3.9.*"
# dependencies = ["pandas==1.3.5", "numpy==1.21.6", "tqdm"]
# ///
# pandas 1.3 as in 2021: the notebook relies on astype("timedelta64[ms]") giving numbers.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The reference for milestone M1: the tracking position of every player in every frame of one video, computed with the
two functions of K_mat's inference notebook (cells 3 and 4 of kmat2019/nfl-1stplace-inference), copied without change
below. Output rows: frame,player,x_mm,y_mm, where x_mm = round(x_interp * 1000), sorted by frame and player.
Usage: uv run reference_alignment.py COMPETITION_DIR GAME_PLAY VIEW OUT.csv   (GAME_PLAY like 57583_000082)
       uv run reference_alignment.py COMPETITION_DIR OUT_DIR                     (all training videos)"""

import sys

import numpy as np
import pandas as pd
from tqdm.auto import tqdm


# ----- notebook cell 3, unchanged -----
def add_track_features(tracks, fps=59.94, snap_frame=10):
    """
    Add column features helpful for syncing with video data.
    """
    tracks = tracks.copy()
    tracks["game_play"] = (
        tracks["gameKey"].astype("str")
        + "_"
        + tracks["playID"].astype("str").str.zfill(6)
    )
    tracks["time"] = pd.to_datetime(tracks["time"])
    snap_dict = (
        tracks.query('event == "ball_snap"')
        .groupby("game_play")["time"]
        .first()
        .to_dict()
    )
    tracks["snap"] = tracks["game_play"].map(snap_dict)
    tracks["isSnap"] = tracks["snap"] == tracks["time"]
    tracks["team"] = tracks["player"].str[0].replace("H", "Home").replace("V", "Away")
    tracks["snap_offset"] = (tracks["time"] - tracks["snap"]).astype(
        "timedelta64[ms]"
    ) / 1_000
    # Estimated video frame
    tracks["est_frame"] = (
        ((tracks["snap_offset"] * fps) + snap_frame).round().astype("int")
    )
    return tracks


# ----- notebook cell 4, unchanged -----
def make_interpolated_tracking(df_tracking, df_helmet):

    df_ref_play_frame = pd.DataFrame(df_helmet["video_frame"].unique())[0].str.rsplit('_', n=2, expand=True).rename(columns={0: 'game_play', 1: 'view', 2:"frame"}).drop("view",axis=1).drop_duplicates()
    df_ref_play_frame["frame"] = df_ref_play_frame["frame"].astype('int')
    df_ref_play_frame = df_ref_play_frame.sort_values(['game_play', "frame"])

    df_list = []

    for keys, _df_tracking in tqdm(df_tracking.groupby(["player", "game_play"])):
        # skip because there are sideline player
        if keys[0] == "H00" or keys[0] == "V00":
            continue
        _df_ref_play_frame = df_ref_play_frame[df_ref_play_frame["game_play"]==keys[1]].copy()
        _df_ref_play_frame = _df_ref_play_frame.drop("game_play",axis=1)

        _df_tracking = _df_tracking.sort_values("est_frame")
        _df_tracking_copy = _df_tracking[["est_frame", "x", "y"]].copy().rename(columns={"est_frame": "next_est_frame", "x":"next_x", "y":"next_y"}).shift(-1).interpolate()
        _df_tracking_copy.iloc[-1, 0] += 1
        _df_tracking = pd.concat([_df_tracking, _df_tracking_copy], axis=1)

        # merge with frame and est_frame
        merged_df = pd.merge_asof(
                _df_ref_play_frame.copy(),
                _df_tracking,
                left_on="frame",
                right_on="est_frame",
                direction="backward",#'nearest',
            )
        df_list.append(merged_df)

    all_merged_df = pd.concat(df_list)
    w_1 = all_merged_df[["x", "y"]].values * ((all_merged_df["next_est_frame"].values-all_merged_df["frame"].values)/(all_merged_df["next_est_frame"].values-all_merged_df["est_frame"].values))[:,np.newaxis]
    w_2 = all_merged_df[["next_x", "next_y"]].values * ((all_merged_df["frame"].values-all_merged_df["est_frame"].values)/(all_merged_df["next_est_frame"].values-all_merged_df["est_frame"].values))[:,np.newaxis]
    all_merged_df["x_interp"] = w_1[:,0] + w_2[:,0]
    all_merged_df["y_interp"] = w_1[:,1] + w_2[:,1]
    all_merged_df = all_merged_df.drop(["next_est_frame", "next_x", "next_y"],axis=1)
    return all_merged_df


def reference(tracking, helmets, game_play, view, out):
    game_key, play_id = (int(part) for part in game_play.split("_"))
    play_tracking = tracking[(tracking["gameKey"] == game_key) & (tracking["playID"] == play_id)]
    video_helmets = helmets[helmets["video_frame"].str.startswith(f"{game_play}_{view}_")]
    merged = make_interpolated_tracking(add_track_features(play_tracking), video_helmets)
    merged = merged.dropna(subset=["x_interp", "y_interp"])
    result = pd.DataFrame(
        {
            "frame": merged["frame"].astype(int),
            "player": merged["player"],
            "x_mm": np.round(merged["x_interp"].values * 1000).astype(np.int64),
            "y_mm": np.round(merged["y_interp"].values * 1000).astype(np.int64),
        }
    ).sort_values(["frame", "player"])
    result.to_csv(out, index=False, header=False)
    print(f"{game_play} {view}: {len(result)} rows, frames {result['frame'].min()}..{result['frame'].max()}")


competition = sys.argv[1]
tracking = pd.read_csv(f"{competition}/train_player_tracking.csv")
helmets = pd.read_csv(f"{competition}/train_baseline_helmets.csv")
if len(sys.argv) == 5:
    reference(tracking, helmets, sys.argv[2], sys.argv[3], sys.argv[4])
else:
    # All training videos: OUT_DIR/reference_<game_play>_<view>.csv
    import glob
    import os
    out_dir = sys.argv[2]
    for path in sorted(glob.glob(f"{competition}/train/*.mp4")):
        game_play, view = os.path.basename(path)[:-4].rsplit("_", 1)
        reference(tracking, helmets, game_play, view, f"{out_dir}/reference_{game_play}_{view}.csv")
