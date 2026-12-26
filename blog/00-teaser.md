# Part 0 — Teaser (LinkedIn post, ~200 words)

> Publish together with Part 1. Replace the bracketed items. Keep every number invented or approved.

---

A few weeks ago our hourly data pipeline went live in production. It has been running since — and I want to write down what I would tell myself before starting.

I'm publishing a 12-part series on building a **Medallion architecture on Azure & Microsoft Fabric**: Service Bus → Azure Functions → Blob → Bronze → Silver → Generic Gold → a consumer-specific data product, with Spark and Delta Lake.

Everything is reproducible. I built a **fictional company with invented data** and a repo you can run on your laptop — the patterns are real, the data is not.

What you'll see, part by part:
• why "latest event wins" silently destroys your current state
• how a watermark can lose records without raising a single error
• how one key arriving as `0` and `"00"` splits a business entity in two
• how to know what a downstream system already has — and send only what changed

Part 1 (architecture on one page) is out today: [Medium link]
Repo: [GitHub link]

Which data-engineering bug cost you the most sleep?

#DataEngineering #ApacheSpark #DeltaLake #MicrosoftFabric #Azure
