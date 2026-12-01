# Schémas observés dans Kafka (échantillonnage réel)

Échantillon : jusqu'à 5000 messages par topic, lus depuis l'offset 0 de chaque partition.
Colonne « présence » : part des messages où le chemin existe. `[]` = élément de tableau.

## bsky.posts (4998 messages)

| Chemin | Présence | Types |
|---|---:|---|
| `_ingest_ts` | 100.0% | float |
| `_source` | 100.0% | string |
| `commit` | 100.0% | object |
| `commit.cid` | 100.0% | string |
| `commit.collection` | 100.0% | string |
| `commit.operation` | 100.0% | string |
| `commit.record` | 100.0% | object |
| `commit.record.` | 0.0% | string |
| `commit.record.$type` | 100.0% | string |
| `commit.record.allow` | 0.7% | array |
| `commit.record.bridgyOriginalText` | 1.2% | string |
| `commit.record.bridgyOriginalUrl` | 1.2% | string |
| `commit.record.community.lexicon.meta.links` | 1.2% | object |
| `commit.record.community.lexicon.meta.links.$type` | 1.2% | string |
| `commit.record.community.lexicon.meta.links.links` | 1.2% | array |
| `commit.record.community.lexicon.meta.links.links[]` | 1.2% | object |
| `commit.record.community.lexicon.meta.links.links[].href` | 1.2% | string |
| `commit.record.community.lexicon.meta.links.links[].mediaType` | 1.2% | string |
| `commit.record.community.lexicon.meta.links.links[].rel` | 1.2% | string |
| `commit.record.createdAt` | 100.0% | string |
| `commit.record.dk.aggemam.bot.createdAt` | 0.0% | string |
| `commit.record.dk.aggemam.bot.id` | 0.0% | string |
| `commit.record.embed` | 52.0% | object |
| `commit.record.embed.$type` | 52.0% | string |
| `commit.record.embed.alt` | 1.0% | string |
| `commit.record.embed.alttext` | 0.1% | null |
| `commit.record.embed.aspectRatio` | 3.4% | object |
| `commit.record.embed.aspectRatio.$type` | 0.2% | string |
| `commit.record.embed.aspectRatio.height` | 3.4% | int |
| `commit.record.embed.aspectRatio.width` | 3.4% | int |
| `commit.record.embed.captions` | 0.9% | array |
| `commit.record.embed.captions[]` | 0.0% | object |
| `commit.record.embed.captions[].file` | 0.0% | object |
| `commit.record.embed.captions[].file.$type` | 0.0% | string |
| `commit.record.embed.captions[].file.mimeType` | 0.0% | string |
| `commit.record.embed.captions[].file.ref` | 0.0% | object |
| `commit.record.embed.captions[].file.ref.$link` | 0.0% | string |
| `commit.record.embed.captions[].file.size` | 0.0% | int |
| `commit.record.embed.captions[].lang` | 0.0% | string |
| `commit.record.embed.external` | 24.0% | null, object |
| `commit.record.embed.external.$type` | 1.8% | string |
| `commit.record.embed.external.aspectRatio` | 0.1% | object |
| `commit.record.embed.external.aspectRatio.height` | 0.1% | int |
| `commit.record.embed.external.aspectRatio.width` | 0.1% | int |
| `commit.record.embed.external.description` | 23.5% | string |
| `commit.record.embed.external.thumb` | 20.6% | object |
| `commit.record.embed.external.thumb.$type` | 20.6% | string |
| `commit.record.embed.external.thumb.mimeType` | 20.6% | string |
| `commit.record.embed.external.thumb.ref` | 20.6% | object |
| `commit.record.embed.external.thumb.ref.$link` | 20.6% | string |
| `commit.record.embed.external.thumb.size` | 20.6% | int |
| `commit.record.embed.external.title` | 23.5% | string |
| `commit.record.embed.external.uri` | 23.5% | string |
| `commit.record.embed.images` | 18.4% | array |
| `commit.record.embed.images[]` | 18.0% | object |
| `commit.record.embed.images[].$type` | 1.3% | string |
| `commit.record.embed.images[].alt` | 18.0% | string |
| `commit.record.embed.images[].aspectRatio` | 15.2% | object |
| `commit.record.embed.images[].aspectRatio.$type` | 0.6% | string |
| `commit.record.embed.images[].aspectRatio.height` | 15.2% | int |
| `commit.record.embed.images[].aspectRatio.width` | 15.2% | int |
| `commit.record.embed.images[].data` | 0.1% | object |
| `commit.record.embed.images[].image` | 18.0% | object |
| `commit.record.embed.images[].image.$type` | 18.0% | string |
| `commit.record.embed.images[].image.mimeType` | 18.0% | string |
| `commit.record.embed.images[].image.ref` | 18.0% | object |
| `commit.record.embed.images[].image.ref.$link` | 18.0% | string |
| `commit.record.embed.images[].image.size` | 18.0% | int |
| `commit.record.embed.items` | 0.4% | array |
| `commit.record.embed.items[]` | 0.4% | object |
| `commit.record.embed.items[].$type` | 0.4% | string |
| `commit.record.embed.items[].alt` | 0.4% | string |
| `commit.record.embed.items[].aspectRatio` | 0.4% | object |
| `commit.record.embed.items[].aspectRatio.height` | 0.4% | int |
| `commit.record.embed.items[].aspectRatio.width` | 0.4% | int |
| `commit.record.embed.items[].image` | 0.4% | object |
| `commit.record.embed.items[].image.$type` | 0.4% | string |
| `commit.record.embed.items[].image.mimeType` | 0.4% | string |
| `commit.record.embed.items[].image.ref` | 0.4% | object |
| `commit.record.embed.items[].image.ref.$link` | 0.4% | string |
| `commit.record.embed.items[].image.size` | 0.4% | int |
| `commit.record.embed.media` | 0.7% | object |
| `commit.record.embed.media.$type` | 0.7% | string |
| `commit.record.embed.media.external` | 0.3% | object |
| `commit.record.embed.media.external.description` | 0.3% | string |
| `commit.record.embed.media.external.thumb` | 0.3% | object |
| `commit.record.embed.media.external.thumb.$type` | 0.3% | string |
| `commit.record.embed.media.external.thumb.mimeType` | 0.3% | string |
| `commit.record.embed.media.external.thumb.ref` | 0.3% | object |
| `commit.record.embed.media.external.thumb.ref.$link` | 0.3% | string |
| `commit.record.embed.media.external.thumb.size` | 0.3% | int |
| `commit.record.embed.media.external.title` | 0.3% | string |
| `commit.record.embed.media.external.uri` | 0.3% | string |
| `commit.record.embed.media.images` | 0.4% | array |
| `commit.record.embed.media.images[]` | 0.4% | object |
| `commit.record.embed.media.images[].alt` | 0.4% | string |
| `commit.record.embed.media.images[].aspectRatio` | 0.4% | object |
| `commit.record.embed.media.images[].aspectRatio.height` | 0.4% | int |
| `commit.record.embed.media.images[].aspectRatio.width` | 0.4% | int |
| `commit.record.embed.media.images[].image` | 0.4% | object |
| `commit.record.embed.media.images[].image.$type` | 0.4% | string |
| `commit.record.embed.media.images[].image.mimeType` | 0.4% | string |
| `commit.record.embed.media.images[].image.ref` | 0.4% | object |
| `commit.record.embed.media.images[].image.ref.$link` | 0.4% | string |
| `commit.record.embed.media.images[].image.size` | 0.4% | int |
| `commit.record.embed.presentation` | 1.2% | string |
| `commit.record.embed.record` | 6.6% | null, object |
| `commit.record.embed.record.$type` | 0.7% | string |
| `commit.record.embed.record.cid` | 5.1% | string |
| `commit.record.embed.record.record` | 0.7% | object |
| `commit.record.embed.record.record.cid` | 0.7% | string |
| `commit.record.embed.record.record.uri` | 0.7% | string |
| `commit.record.embed.record.uri` | 5.1% | string |
| `commit.record.embed.video` | 4.8% | null, object |
| `commit.record.embed.video.$type` | 4.3% | string |
| `commit.record.embed.video.mimeType` | 4.3% | string |
| `commit.record.embed.video.ref` | 4.3% | object |
| `commit.record.embed.video.ref.$link` | 4.3% | string |
| `commit.record.embed.video.size` | 4.3% | int |
| `commit.record.external` | 0.0% | object |
| `commit.record.external.description` | 0.0% | string |
| `commit.record.external.thumb` | 0.0% | object |
| `commit.record.external.thumb.$type` | 0.0% | string |
| `commit.record.external.thumb.mimeType` | 0.0% | string |
| `commit.record.external.thumb.ref` | 0.0% | object |
| `commit.record.external.thumb.ref.$link` | 0.0% | string |
| `commit.record.external.thumb.size` | 0.0% | int |
| `commit.record.external.title` | 0.0% | string |
| `commit.record.external.uri` | 0.0% | string |
| `commit.record.facets` | 37.4% | array |
| `commit.record.facets[]` | 35.5% | object |
| `commit.record.facets[].$type` | 3.9% | string |
| `commit.record.facets[].features` | 35.5% | array |
| `commit.record.facets[].features[]` | 35.5% | object |
| `commit.record.facets[].features[].$type` | 35.5% | string |
| `commit.record.facets[].features[].address` | 0.0% | string |
| `commit.record.facets[].features[].collection` | 0.0% | string |
| `commit.record.facets[].features[].did` | 2.5% | null, string |
| `commit.record.facets[].features[].label` | 0.1% | string |
| `commit.record.facets[].features[].number` | 0.0% | int |
| `commit.record.facets[].features[].tag` | 19.7% | null, string |
| `commit.record.facets[].features[].tokenId` | 0.0% | string |
| `commit.record.facets[].features[].uri` | 23.0% | null, string |
| `commit.record.facets[].index` | 35.5% | object |
| `commit.record.facets[].index.$type` | 1.5% | string |
| `commit.record.facets[].index.byteEnd` | 35.5% | int |
| `commit.record.facets[].index.byteStart` | 35.5% | int |
| `commit.record.facets[].type` | 0.0% | string |
| `commit.record.fediverseId` | 0.0% | string |
| `commit.record.fullTags` | 0.0% | string |
| `commit.record.fullText` | 0.0% | string |
| `commit.record.hiddenReplies` | 0.7% | array |
| `commit.record.image` | 0.0% | null |
| `commit.record.labels` | 1.1% | object |
| `commit.record.labels.$type` | 1.1% | string |
| `commit.record.labels.values` | 1.1% | array |
| `commit.record.labels.values[]` | 0.9% | object |
| `commit.record.labels.values[].$type` | 0.0% | string |
| `commit.record.labels.values[].val` | 0.9% | string |
| `commit.record.langs` | 78.3% | array |
| `commit.record.langs[]` | 77.6% | string |
| `commit.record.reply` | 38.2% | object |
| `commit.record.reply.$type` | 1.0% | string |
| `commit.record.reply.parent` | 38.2% | object |
| `commit.record.reply.parent.$type` | 0.9% | string |
| `commit.record.reply.parent.__hasImage` | 0.0% | int |
| `commit.record.reply.parent.__isReply` | 0.0% | int |
| `commit.record.reply.parent.__msg` | 0.0% | string |
| `commit.record.reply.parent.__pages` | 0.0% | string |
| `commit.record.reply.parent.cid` | 38.2% | string |
| `commit.record.reply.parent.commit` | 0.6% | object |
| `commit.record.reply.parent.commit.cid` | 0.6% | string |
| `commit.record.reply.parent.commit.rev` | 0.6% | string |
| `commit.record.reply.parent.uri` | 38.2% | string |
| `commit.record.reply.parent.validationStatus` | 0.6% | string |
| `commit.record.reply.root` | 38.2% | object |
| `commit.record.reply.root.$type` | 1.0% | string |
| `commit.record.reply.root.__hasImage` | 0.0% | int |
| `commit.record.reply.root.__isReply` | 0.0% | int |
| `commit.record.reply.root.__msg` | 0.0% | string |
| `commit.record.reply.root.__pages` | 0.0% | string |
| `commit.record.reply.root.cid` | 38.2% | string |
| `commit.record.reply.root.commit` | 0.6% | object |
| `commit.record.reply.root.commit.cid` | 0.6% | string |
| `commit.record.reply.root.commit.rev` | 0.6% | string |
| `commit.record.reply.root.uri` | 38.2% | string |
| `commit.record.reply.root.validationStatus` | 0.6% | string |
| `commit.record.tags` | 0.9% | array |
| `commit.record.tags[]` | 0.2% | string |
| `commit.record.text` | 100.0% | string |
| `commit.record.type` | 0.1% | string |
| `commit.record.via` | 0.2% | string |
| `commit.rev` | 100.0% | string |
| `commit.rkey` | 100.0% | string |
| `cursor` | 100.0% | int |
| `did` | 100.0% | string |
| `kind` | 100.0% | string |
| `time_us` | 100.0% | int |

Répartitions :

- `operation=create` : 4996 (100.0%)
- `facet:app.bsky.richtext.facet#tag` : 3567 (71.4%)
- `lang:en` : 2565 (51.3%)
- `facet:app.bsky.richtext.facet#link` : 1256 (25.1%)
- `embed:app.bsky.embed.external` : 1173 (23.5%)
- `embed:app.bsky.embed.images` : 900 (18.0%)
- `lang:en-US` : 261 (5.2%)
- `embed:app.bsky.embed.record` : 257 (5.1%)
- `embed:app.bsky.embed.video` : 213 (4.3%)
- `lang:ja` : 179 (3.6%)
- `lang:de` : 155 (3.1%)
- `lang:es` : 155 (3.1%)
- `facet:app.bsky.richtext.facet#mention` : 131 (2.6%)
- `lang:fr` : 117 (2.3%)
- `lang:pt` : 116 (2.3%)
- `lang:en-GB` : 53 (1.1%)
- `lang:nl` : 43 (0.9%)
- `embed:app.bsky.embed.recordWithMedia` : 35 (0.7%)
- `lang:ja-JP` : 28 (0.6%)
- `lang:tr` : 25 (0.5%)
- `lang:ko` : 23 (0.5%)
- `lang:it` : 19 (0.4%)
- `lang:cs` : 18 (0.4%)
- `embed:app.bsky.embed.gallery` : 18 (0.4%)
- `lang:zh` : 16 (0.3%)
- `lang:cs-CZ` : 14 (0.3%)
- `lang:pl` : 14 (0.3%)
- `lang:sv` : 12 (0.2%)
- `lang:sk` : 12 (0.2%)
- `lang:ca` : 11 (0.2%)
- `lang:fi` : 10 (0.2%)
- `lang:th` : 9 (0.2%)
- `lang:ar` : 8 (0.2%)
- `lang:ro` : 8 (0.2%)
- `lang:uk` : 7 (0.1%)
- `lang:ru` : 6 (0.1%)
- `facet:blue.poll.post.facet#option` : 5 (0.1%)
- `lang:da` : 4 (0.1%)
- `lang:nb` : 4 (0.1%)
- `lang:pt-BR` : 3 (0.1%)

## bsky.likes (4998 messages)

| Chemin | Présence | Types |
|---|---:|---|
| `_ingest_ts` | 100.0% | float |
| `_source` | 100.0% | string |
| `commit` | 100.0% | object |
| `commit.cid` | 100.0% | string |
| `commit.collection` | 100.0% | string |
| `commit.operation` | 100.0% | string |
| `commit.record` | 100.0% | object |
| `commit.record.$type` | 100.0% | string |
| `commit.record.createdAt` | 100.0% | string |
| `commit.record.subject` | 100.0% | object |
| `commit.record.subject.$type` | 0.5% | string |
| `commit.record.subject.cid` | 100.0% | string |
| `commit.record.subject.uri` | 100.0% | string |
| `commit.record.via` | 14.3% | object |
| `commit.record.via.$type` | 0.0% | string |
| `commit.record.via.cid` | 14.3% | string |
| `commit.record.via.uri` | 14.3% | string |
| `commit.rev` | 100.0% | string |
| `commit.rkey` | 100.0% | string |
| `cursor` | 100.0% | int |
| `did` | 100.0% | string |
| `kind` | 100.0% | string |
| `time_us` | 100.0% | int |

Répartitions :

- `operation=create` : 4998 (100.0%)

## bsky.reposts (3332 messages)

| Chemin | Présence | Types |
|---|---:|---|
| `_ingest_ts` | 100.0% | float |
| `_source` | 100.0% | string |
| `commit` | 100.0% | object |
| `commit.cid` | 100.0% | string |
| `commit.collection` | 100.0% | string |
| `commit.operation` | 100.0% | string |
| `commit.record` | 100.0% | object |
| `commit.record.$type` | 100.0% | string |
| `commit.record.createdAt` | 100.0% | string |
| `commit.record.subject` | 100.0% | object |
| `commit.record.subject.$type` | 0.9% | string |
| `commit.record.subject.cid` | 100.0% | string |
| `commit.record.subject.uri` | 100.0% | string |
| `commit.record.via` | 23.4% | object |
| `commit.record.via.cid` | 23.4% | string |
| `commit.record.via.uri` | 23.4% | string |
| `commit.rev` | 100.0% | string |
| `commit.rkey` | 100.0% | string |
| `cursor` | 100.0% | int |
| `did` | 100.0% | string |
| `kind` | 100.0% | string |
| `time_us` | 100.0% | int |

Répartitions :

- `operation=create` : 3332 (100.0%)

## bsky.follows (4998 messages)

| Chemin | Présence | Types |
|---|---:|---|
| `_ingest_ts` | 100.0% | float |
| `_source` | 100.0% | string |
| `commit` | 100.0% | object |
| `commit.cid` | 100.0% | string |
| `commit.collection` | 100.0% | string |
| `commit.operation` | 100.0% | string |
| `commit.record` | 100.0% | object |
| `commit.record.$type` | 100.0% | string |
| `commit.record.createdAt` | 100.0% | string |
| `commit.record.subject` | 100.0% | string |
| `commit.record.via` | 8.3% | object |
| `commit.record.via.cid` | 8.3% | string |
| `commit.record.via.uri` | 8.3% | string |
| `commit.rev` | 100.0% | string |
| `commit.rkey` | 100.0% | string |
| `cursor` | 100.0% | int |
| `did` | 100.0% | string |
| `kind` | 100.0% | string |
| `time_us` | 100.0% | int |

Répartitions :

- `operation=create` : 4998 (100.0%)

## bsky.deletes (4998 messages)

| Chemin | Présence | Types |
|---|---:|---|
| `_ingest_ts` | 100.0% | float |
| `_source` | 100.0% | string |
| `commit` | 100.0% | object |
| `commit.collection` | 100.0% | string |
| `commit.operation` | 100.0% | string |
| `commit.rev` | 100.0% | string |
| `commit.rkey` | 100.0% | string |
| `cursor` | 100.0% | int |
| `did` | 100.0% | string |
| `kind` | 100.0% | string |
| `time_us` | 100.0% | int |

Répartitions :

- `operation=delete` : 4998 (100.0%)
- `collection=app.bsky.graph.follow` : 2264 (45.3%)
- `collection=app.bsky.feed.like` : 1476 (29.5%)
- `collection=app.bsky.feed.post` : 822 (16.4%)
- `collection=app.bsky.feed.repost` : 436 (8.7%)

## bsky.dlq (0 messages)

_(aucun message)_
