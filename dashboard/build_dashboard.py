"""Create a self-contained dashboard from the actual Gold Parquet tables."""
import argparse
from pathlib import Path
import pandas as pd
import plotly.express as px
import html

p=argparse.ArgumentParser()
p.add_argument("parquet_root",type=Path)
p.add_argument("output",type=Path)
args=p.parse_args()
def table(name):
    frame = pd.read_parquet(args.parquet_root/name)
    for column in ("sales_gbp", "avg_spend"):
        if column in frame:
            frame[column] = pd.to_numeric(frame[column])
    return frame

products=table("products")
monthly=table("monthly").sort_values("month")
countries=table("countries")
metrics=table("retention_metrics").iloc[0]
quality=table("quality").iloc[0]
segments=table("customer_segments")
top=products.nlargest(10,"sales_gbp")
charts=[
    ("Monthly merchandise sales",px.line(monthly,x="month",y="sales_gbp",markers=True),f"Highest monthly sales: £{monthly.sales_gbp.max():,.0f}. December 2011 is partial."),
    ("Top selling products by value",px.bar(top.sort_values("sales_gbp"),x="sales_gbp",y="stock_code",hover_data=["description","units"],orientation="h"),f"Revenue leader: {top.iloc[0].stock_code}, £{top.iloc[0].sales_gbp:,.0f}."),
    ("Sales by country",px.bar(countries.nlargest(10,"sales_gbp"),x="country",y="sales_gbp"),f"Leading country: {countries.loc[countries.sales_gbp.idxmax(),'country']}."),
    ("Observed repeat purchase rate",px.bar(segments,x="segment",y="repeat_rate",hover_data=["customers"]),f"Test cohort: {int(metrics.test_customers):,} identified customers.")
]
replay_path = args.parquet_root / "replay_daily"
if replay_path.exists():
    replay = table("replay_daily").sort_values("day")
    charts.append(("November 2011 streaming replay", px.bar(replay, x="day", y="lines"), f"{int(replay.lines.sum()):,} real sales lines replayed into {len(replay)} daily windows."))
cards=[]
for i,(title,fig,caption) in enumerate(charts):
    fig.update_layout(template="plotly_white",height=350,margin=dict(l=30,r=20,b=50,t=30),font=dict(family="Arial",color="#14314d"))
    cards.append(f"<article><h2>{html.escape(title)}</h2>{fig.to_html(full_html=False,include_plotlyjs=(i==0),config={'responsive':True,'displayModeBar':False})}<p>{html.escape(caption)}</p></article>")
page=f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>RetailLens Azure</title><style>body{{background:#f2f6fb;color:#19334e;font-family:Arial;margin:0}}main{{max-width:1400px;margin:auto;padding:28px}}header{{background:#123653;color:white;padding:30px;border-radius:16px}}h1{{margin:0 0 12px}}.metrics,.charts{{display:grid;gap:16px;margin:22px 0}}.metrics{{grid-template-columns:repeat(4,1fr)}}.charts{{grid-template-columns:repeat(2,minmax(0,1fr))}}article,.metric{{background:white;border:1px solid #dce5ed;border-radius:12px;padding:16px}}.metric strong{{display:block;font-size:27px;margin-top:8px}}h2{{font-size:18px}}p{{line-height:1.5}}@media(max-width:720px){{.metrics,.charts{{grid-template-columns:1fr}}}}</style></head><body><main><header><h1>RetailLens Azure</h1><p>Online Retail II | Azure Databricks Gold analytics</p></header><section class="metrics"><div class="metric">Raw lines<strong>{int(quality.raw_lines):,}</strong></div><div class="metric">Eligible invoices<strong>{int(quality.invoices):,}</strong></div><div class="metric">Repeat rate<strong>{metrics.repeat_rate:.1%}</strong></div><div class="metric">Model ROC AUC<strong>{metrics.roc_auc:.3f}</strong></div></section><section class="charts">{''.join(cards)}</section></main></body></html>"""
args.output.parent.mkdir(parents=True,exist_ok=True)
args.output.write_text(page,encoding="utf-8")


