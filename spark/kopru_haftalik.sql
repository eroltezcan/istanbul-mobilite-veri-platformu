-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac                          AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1)   AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON  b.kopru = g.kopru
  AND b.saat  = g.saat
  AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.
SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: BroadcastHashJoin. Planda BroadcastExchange ve BroadcastHashJoin var (BuildRight:
-- g tarafı her göreve kopyalandı); Exchange, Sort ve SortMergeJoin yok.
-- Join'in iki tarafı da lake.gold.kopru_saatlik; .files tablosuna göre bu tablo tek bir
-- Parquet dosyası ve yaklaşık 209 KB. Bu boyut broadcast eşiğinin
-- (spark.sql.autoBroadcastJoinThreshold, varsayılan 10 MB) çok altında olduğu için Spark
-- tablonun bir kopyasını her göreve gönderdi; iki tarafı da shuffle edip sıralayan
-- sort-merge join'e gerek kalmadı.


-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Partition ekler miydiniz?
-- Cevap: Tablo 1 dosyadan oluşuyor, dosya 260,7 KB (37.226 satır).
-- Partition eklemezdim. Iceberg bir dosyayı 512 MB'a kadar doldurur; partition ancak her
-- parçada yüzlerce MB veri olduğunda kazandırır. Uygulama 4'te kopru_saatlik tarihe göre
-- bölününce 1 dosya (206,7 KB) yerine 343 küçük dosya (ortalama 3,0 KB) oluştu ve
-- Galata saat 3 bütün yıl sorusu 0,5 sn'den 1,8 sn'ye çıktı (yaklaşık 3 kat yavaş).
-- Haftalık tablo da 260 KB'lık küçük bir tablo ve bakım ekibinin sorusu yılın bütün
-- günlerini okuyor; partition burada yalnızca küçük dosya sorunu yaratır.

-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü. Adım 2'de saat 03.00'teki ortalama oynaması en yüksek
-- köprü bu (ort_oynama 13.1 araç); ikinci sıradaki Haliç'in (7.2) yaklaşık iki katı.
-- Bu köprüde gece trafiği bir haftadan ötekine en çok değişiyor, bu yüzden geçen haftanın
-- değeri bu hafta için en az güvenilir tahmin. En güvenilir köprü Galata (4.5).
