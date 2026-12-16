INSERT INTO plants (code, name)
VALUES ('PLANT-01', 'Main Manufacturing Plant')
ON CONFLICT (code) DO NOTHING;

INSERT INTO warehouses (plant_id, code, name)
SELECT p.id, 'WH-01', 'Central Warehouse'
FROM plants p
WHERE p.code = 'PLANT-01'
ON CONFLICT (plant_id, code) DO NOTHING;

INSERT INTO zones (warehouse_id, code, name)
SELECT w.id, v.code, v.name
FROM warehouses w
JOIN plants p ON p.id = w.plant_id
CROSS JOIN (
  VALUES
    ('ZONE-A', 'High-Runner Zone A'),
    ('ZONE-B', 'Storage Zone B')
) AS v(code, name)
WHERE p.code = 'PLANT-01' AND w.code = 'WH-01'
ON CONFLICT (warehouse_id, code) DO NOTHING;

INSERT INTO bins (zone_id, code)
SELECT z.id, v.bin_code
FROM (
  VALUES
    ('ZONE-A', 'A-12'),
    ('ZONE-B', 'B-05')
) AS v(zone_code, bin_code)
JOIN zones z ON z.code = v.zone_code
JOIN warehouses w ON w.id = z.warehouse_id
JOIN plants p ON p.id = w.plant_id
WHERE p.code = 'PLANT-01' AND w.code = 'WH-01'
ON CONFLICT (code) DO NOTHING;
