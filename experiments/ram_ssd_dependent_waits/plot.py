"""Show every independent process and its same-clock pre-action decomposition."""
import argparse
import json
from pathlib import Path
from statistics import mean, median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def draw(analysis, output):
    data = json.loads(analysis.read_bytes())["samples"].values()
    groups = [[r for r in data if r["chains"]==chains and r["backend"]==medium]
              for chains in (1,16) for medium in ("ram","ssd")]
    if any(len(g)!=3 for g in groups):
        raise ValueError("expected the four frozen 3-process cohorts")
    colors = ["#087461","#ba5d22"] * 2
    labels = ["RAM · 1", "SSD · 1", "RAM · 16", "SSD · 16"]
    fig,axes=plt.subplots(1,2,figsize=(10.2,4.8),gridspec_kw={"width_ratios":[1,1.3]})
    for i,g in enumerate(groups):
        values=[v["gpu_first_chain_start_to_last_finish_ns"]/1e6 for v in g]
        axes[0].scatter([i+x for x in (-.13,0,.13)],values,s=37,color=colors[i],zorder=3)
        axes[0].plot([i-.24,i+.24],[median(values)]*2,color=colors[i],linewidth=1.5)
    axes[0].set_ylabel("GPU makespan (ms)")
    axes[0].set_title("Workload completion",loc="left",fontweight="bold")
    fields=["admit_to_selection_ns","selection_to_observed_eligibility_ns","eligible_to_queue_ns","first_queue_ns","first_dispatch_to_action_ns"]
    names=["Source binding","Owner observes eligibility","Eligible to queue","Worker queue","Dispatch to action"]
    palette=["#235578","#50a9af","#caa44c","#b56d44","#665486"]
    for i,g in enumerate(groups):
        left=0
        for key,name,color in zip(fields,names,palette):
            val=mean(v["distributions"][key]["mean"] for v in g)/1e3
            axes[1].barh(i,val,left=left,color=color,label=name if i==0 else None,height=.55)
            left+=val
    axes[1].set_xlabel("Host time per request (µs)")
    axes[1].set_yticks(range(4),labels)
    axes[1].invert_yaxis()
    axes[1].set_title("Admission to first physical action",loc="left",fontweight="bold")
    axes[0].set_xticks(range(4),labels,rotation=18)
    axes[0].set_ylim(bottom=0)
    axes[0].set_xlabel("Backend · chains")
    axes[1].legend(loc="upper center",bbox_to_anchor=(.5,-.18),frameon=False,fontsize=8,ncol=2)
    for ax in axes:
        ax.set_axisbelow(True)
        ax.spines[["top","right"]].set_visible(False)
    axes[0].grid(axis="y",alpha=.2)
    axes[1].grid(axis="x",alpha=.2)
    fig.subplots_adjust(left=.09,right=.98,wspace=.30,bottom=.26,top=.90)
    if output.exists(): raise FileExistsError(output)
    fig.savefig(output,dpi=160,facecolor="white")
    plt.close(fig)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("analysis",type=Path)
    p.add_argument("output",type=Path)
    a=p.parse_args()
    draw(a.analysis,a.output)
