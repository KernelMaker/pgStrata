/*-------------------------------------------------------------------------
 *
 * strata_filemap.c
 *	  File map: index over all layers for a timeline.
 *
 * Copyright (c) 2026, Zhao Song
 *
 * IDENTIFICATION
 *	  src/backend/storage/strata/strata_filemap.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "storage/strata/strata_filemap.h"

void
StrataFileMapInit(StrataFileMap *map)
{
	memset(map, 0, sizeof(StrataFileMap));
	map->num_l0 = 0;
	map->num_l1 = 0;
	map->num_images = 0;
	map->num_frozen = 0;
	map->memtable = NULL;
}

/*
 * Insert a layer descriptor into the appropriate array.
 *
 * L0:    sorted by lsn_end descending (newest first).
 * L1:    sorted by key_start ascending (for key-range lookup).
 * Image: sorted by (key_start, lsn_start) ascending.  Unlike L1s,
 *        image key ranges from different generations may overlap, so
 *        lookups scan all covering entries.
 */
void
StrataFileMapInsert(StrataFileMap *map, const StrataLayerDesc *desc)
{
	int		i;
	int		insert_pos;

	if (desc->kind == STRATA_LAYER_IMAGE)
	{
		if (map->num_images >= STRATA_MAX_IMAGE_LAYERS)
		{
			elog(WARNING, "strata layer map: maximum image layers (%d) reached",
				 STRATA_MAX_IMAGE_LAYERS);
			return;
		}

		insert_pos = map->num_images;
		for (i = 0; i < map->num_images; i++)
		{
			int		cmp = StrataKeyCmp(&desc->key_start,
									   &map->image_layers[i].key_start);

			if (cmp < 0 ||
				(cmp == 0 &&
				 desc->lsn_start <= map->image_layers[i].lsn_start))
			{
				insert_pos = i;
				break;
			}
		}

		if (insert_pos < map->num_images)
		{
			memmove(&map->image_layers[insert_pos + 1],
					&map->image_layers[insert_pos],
					sizeof(StrataLayerDesc) * (map->num_images - insert_pos));
		}

		map->image_layers[insert_pos] = *desc;
		map->num_images++;
	}
	else if (desc->kind == STRATA_LAYER_L1)
	{
		/* L1: sorted by key_start ascending */
		if (map->num_l1 >= STRATA_MAX_L1_LAYERS)
		{
			elog(WARNING, "strata layer map: maximum L1 layers (%d) reached",
				 STRATA_MAX_L1_LAYERS);
			return;
		}

		insert_pos = map->num_l1;
		for (i = 0; i < map->num_l1; i++)
		{
			if (StrataKeyCmp(&desc->key_start, &map->l1_layers[i].key_start) <= 0)
			{
				insert_pos = i;
				break;
			}
		}

		if (insert_pos < map->num_l1)
		{
			memmove(&map->l1_layers[insert_pos + 1],
					&map->l1_layers[insert_pos],
					sizeof(StrataLayerDesc) * (map->num_l1 - insert_pos));
		}

		map->l1_layers[insert_pos] = *desc;
		map->num_l1++;
	}
	else
	{
		/* L0: sorted by lsn_end descending */
		if (map->num_l0 >= STRATA_MAX_L0_LAYERS)
		{
			elog(WARNING, "strata layer map: maximum L0 layers (%d) reached",
				 STRATA_MAX_L0_LAYERS);
			return;
		}

		insert_pos = map->num_l0;
		for (i = 0; i < map->num_l0; i++)
		{
			if (desc->lsn_end >= map->l0_layers[i].lsn_end)
			{
				insert_pos = i;
				break;
			}
		}

		if (insert_pos < map->num_l0)
		{
			memmove(&map->l0_layers[insert_pos + 1],
					&map->l0_layers[insert_pos],
					sizeof(StrataLayerDesc) * (map->num_l0 - insert_pos));
		}

		map->l0_layers[insert_pos] = *desc;
		map->num_l0++;
	}
}

void
StrataFileMapRemove(StrataFileMap *map, const char *filepath)
{
	int		i;

	/* Search L0 */
	for (i = 0; i < map->num_l0; i++)
	{
		if (strcmp(map->l0_layers[i].filepath, filepath) == 0)
		{
			if (i < map->num_l0 - 1)
			{
				memmove(&map->l0_layers[i],
						&map->l0_layers[i + 1],
						sizeof(StrataLayerDesc) * (map->num_l0 - i - 1));
			}
			map->num_l0--;
			return;
		}
	}

	/* Search L1 */
	for (i = 0; i < map->num_l1; i++)
	{
		if (strcmp(map->l1_layers[i].filepath, filepath) == 0)
		{
			if (i < map->num_l1 - 1)
			{
				memmove(&map->l1_layers[i],
						&map->l1_layers[i + 1],
						sizeof(StrataLayerDesc) * (map->num_l1 - i - 1));
			}
			map->num_l1--;
			return;
		}
	}

	/* Search image layers */
	for (i = 0; i < map->num_images; i++)
	{
		if (strcmp(map->image_layers[i].filepath, filepath) == 0)
		{
			if (i < map->num_images - 1)
			{
				memmove(&map->image_layers[i],
						&map->image_layers[i + 1],
						sizeof(StrataLayerDesc) * (map->num_images - i - 1));
			}
			map->num_images--;
			return;
		}
	}

	elog(WARNING, "strata layer map: layer not found for removal: %s",
		 filepath);
}

void
StrataFileMapAddFrozen(StrataFileMap *map, StrataMemTable *layer)
{
	if (map->num_frozen >= STRATA_MAX_FROZEN_MEMTABLES)
	{
		elog(WARNING, "strata layer map: maximum frozen layers (%d) reached",
			 STRATA_MAX_FROZEN_MEMTABLES);
		return;
	}

	map->frozen_memtables[map->num_frozen] = layer;
	map->num_frozen++;
}

void
StrataFileMapRemoveFrozen(StrataFileMap *map, StrataMemTable *layer)
{
	int		i;

	for (i = 0; i < map->num_frozen; i++)
	{
		if (map->frozen_memtables[i] == layer)
		{
			/* Shift remaining entries left */
			if (i < map->num_frozen - 1)
			{
				memmove(&map->frozen_memtables[i],
						&map->frozen_memtables[i + 1],
						sizeof(StrataMemTable *) * (map->num_frozen - i - 1));
			}
			map->num_frozen--;
			return;
		}
	}

	elog(WARNING, "strata layer map: frozen layer not found for removal");
}

StrataFileMapSearchResult
StrataFileMapSearch(StrataFileMap *map,
					 const StrataKey *key,
					 XLogRecPtr lsn)
{
	StrataFileMapSearchResult result;
	StrataMemTableEntry inmem_entry;
	int			i;

	memset(&result, 0, sizeof(result));
	result.type = STRATA_LAYER_NONE;

	/* 1. Check open in-memory layer */
	if (map->memtable != NULL)
	{
		if (StrataMemTableGet(map->memtable, key, lsn, &inmem_entry))
		{
			result.type = STRATA_FOUND_MEMTABLE;
			result.inmem_layer = map->memtable;
			result.inmem_entry = inmem_entry;
			return result;
		}
	}

	/* 2. Check frozen in-memory layers (newest first = last in array) */
	for (i = map->num_frozen - 1; i >= 0; i--)
	{
		if (StrataMemTableGet(map->frozen_memtables[i], key, lsn, &inmem_entry))
		{
			result.type = STRATA_FOUND_MEMTABLE;
			result.inmem_layer = map->frozen_memtables[i];
			result.inmem_entry = inmem_entry;
			return result;
		}
	}

	/* 3. Check L0 on-disk layers (sorted by lsn_end descending = newest first) */
	for (i = 0; i < map->num_l0; i++)
	{
		StrataLayerDesc *ld = &map->l0_layers[i];

		if (ld->lsn_start > lsn)
			continue;
		if (StrataKeyCmp(key, &ld->key_start) < 0 ||
			StrataKeyCmp(key, &ld->key_end) >= 0)
			continue;

		result.type = STRATA_LAYER_ONDISK;
		result.ondisk_layer = ld;
		return result;
	}

	/* 4. Check L1 on-disk layers (sorted by key_start ascending, at most one match) */
	for (i = 0; i < map->num_l1; i++)
	{
		StrataLayerDesc *ld = &map->l1_layers[i];

		if (ld->lsn_start > lsn)
			continue;
		if (StrataKeyCmp(key, &ld->key_start) < 0 ||
			StrataKeyCmp(key, &ld->key_end) >= 0)
			continue;

		result.type = STRATA_LAYER_ONDISK;
		result.ondisk_layer = ld;
		return result;
	}

	return result;
}
