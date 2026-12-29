# Teaser (LinkedIn post, ~200 words)

> Publish together with Part 1. Replace the bracketed items. Keep every number invented or approved.

---

A few weeks ago our hourly data pipeline went live in production. It has been running since — and I want to write down what I would tell myself before starting.

I'm publishing a **5-part series**, *Medallion Architecture on Fabric*, on building a Medallion architecture on Azure & Microsoft Fabric: Service Bus → Azure Functions → Blob → Bronze → Silver → Generic Gold → a consumer-specific data product, with Spark and Delta Lake.

Everything is reproducible: a **fictional company, invented data**, and a repo you can run on your laptop. The patterns are real; the data is not.

The five parts:
1. Foundations — architecture, ingestion, Bronze
2. Modeling the truth — Silver, Generic Gold, joining four topics
3. Serving a consumer — business rules as code, full vs delta
4. Reliability and testing — locks, reconciliation, invariant checks, replay
5. The pipeline chain — orchestration, go-live, lessons

Along the way: why "latest event wins" silently destroys your data, how a cursor can lose files without a single error, how one key arriving as `0` and `"00"` splits a business entity in two, why a lock can be one conditional Delta `MERGE`, and how an hourly run went from 78 minutes before tuning to under 50 at peak load, and to about 10 when nothing has changed.

Part 1 is out today: [LinkedIn article link] (also on Medium: [Medium link]) · Repo: [GitHub link]

Which data-engineering bug cost you the most sleep?

#DataEngineering #ApacheSpark #DeltaLake #MicrosoftFabric #Azure
