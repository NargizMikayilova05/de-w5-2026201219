# Qərar Jurnalı (DECISIONS.md)

1. **Join strategiyası — Broadcast Join seçildi**
   - **Rədd edilən alternativ:** SortMergeJoin (broadcast-sız, 3.52 san).
   - **Səbəb:** zones_2026201219.csv kiçik ölçü cədvəlidir. Broadcast Join şəbəkə shuffle əməliyyatını aradan qaldırır və daha səmərəlidir.

2. **Skew həlli — 8 bucket ilə Salting yoxlanıldı**
   - **Rədd edilən alternativ:** Dəyişikliksiz tək mərhələli groupBy.
   - **Səbəb:** 127 nömrəli zona datanın 54.32%-ni (2,850,100 sətir) təşkil edir. Salting yükü partition-lar arasında bərabər bölür; lokal mühitdə əlavə shuffle səbəbilə bir qədər vaxt (1.57 san vs 1.12 san) aparsa da, böyük klasterdə yaddaş xətasının (OOM) qarşısını alır.

3. **Data Lake partition açarı — trip_date seçildi**
   - **Rədd edilən alternativ:** pickup_zone üzrə partitionlama.
   - **Səbəb:** Zona paylanması güclü skew-a malikdir (127-ci zona 54.32%). trip_date üzrə partitionlama 84 balanslı qovluq/fayl yaratdı və tarix filtrlərində Partition Pruning (PartitionFilters) işləyir.
