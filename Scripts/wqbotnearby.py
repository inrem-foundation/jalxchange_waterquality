import functions_framework
from google.cloud import bigquery
import os
from flask import jsonify
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict

# Global client for warm connections
bq_client = bigquery.Client(project="inrem-data-warehouse")

def clean_val(val):
    if val is None: return ""
    return str(val).replace('\n', ' ').replace('\r', ' ').strip()

def fetch_properties(u_lat, u_lon):
    query = """
        SELECT loc_village, parameter, value, unit, latitude, longitude,
               ST_DISTANCE(ST_GEOGPOINT(longitude, latitude), ST_GEOGPOINT(@u_lon, @u_lat)) AS dist_meters
        FROM `inrem-data-warehouse.ibm_data.properties`
        WHERE latitude IS NOT NULL AND longitude IS NOT NULL
        ORDER BY dist_meters ASC LIMIT 100
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("u_lat", "FLOAT64", u_lat),
        bigquery.ScalarQueryParameter("u_lon", "FLOAT64", u_lon),
    ])
    return list(bq_client.query(query, job_config=job_config).result())

def fetch_habitations(u_lat, u_lon):
    query = """
        SELECT village, block, district, parameter, Latitude, Longitude,
               ST_DISTANCE(ST_GEOGPOINT(Longitude, Latitude), ST_GEOGPOINT(@u_lon, @u_lat)) AS dist_meters
        FROM `inrem-data-warehouse.datagovin.affected_habitations`
        WHERE Latitude IS NOT NULL AND Longitude IS NOT NULL
        ORDER BY dist_meters ASC LIMIT 100
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("u_lat", "FLOAT64", u_lat),
        bigquery.ScalarQueryParameter("u_lon", "FLOAT64", u_lon),
    ])
    return list(bq_client.query(query, job_config=job_config).result())

def fetch_district_summary(u_lat, u_lon):
    query = """
        SELECT state, district, Fluoride, Salinity, Nitrate, Iron, Arsenic, 
               district_avg_latitude, district_avg_longitude,
               ST_DISTANCE(ST_GEOGPOINT(district_avg_longitude, district_avg_latitude), ST_GEOGPOINT(@u_lon, @u_lat)) AS dist_meters
        FROM `inrem-data-warehouse.datagovin.aff_habs_district_summary`
        WHERE district_avg_latitude IS NOT NULL AND district_avg_longitude IS NOT NULL
        ORDER BY dist_meters ASC LIMIT 1
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("u_lat", "FLOAT64", u_lat),
        bigquery.ScalarQueryParameter("u_lon", "FLOAT64", u_lon),
    ])
    return list(bq_client.query(query, job_config=job_config).result())

def fetch_cgwb_historical(u_lat, u_lon):
    query = """
        WITH unified AS (
            SELECT Well_ID, State, District, Taluka AS Block, Site AS Village, Latitude, Longitude,
                   pH, EC, CO3, HCO3, Cl, SO4, NO3, PO4, TH, Ca, Mg, Na, K, F, TDS, SiO2, NULL AS U_ppb
            FROM `inrem-data-warehouse.CGWB_WQ_Data.main_2020`
            UNION ALL
            SELECT Well_ID, State, District, Block, Location AS Village, Latitude, Longitude,
                   pH, EC, CO3, HCO3, Cl, SO4, NO3, PO4, TH, Ca, Mg, Na, K, F, TDS, SiO2, U_ppb
            FROM `inrem-data-warehouse.CGWB_WQ_Data.main_2021`
        ),
        grouped AS (
            SELECT 
                Well_ID,
                ANY_VALUE(State) as state,
                ANY_VALUE(District) as district,
                ANY_VALUE(Block) as block,
                ANY_VALUE(Village) as village,
                AVG(SAFE_CAST(Latitude AS FLOAT64)) as lat,
                AVG(SAFE_CAST(Longitude AS FLOAT64)) as lon,
                ROUND(AVG(SAFE_CAST(pH AS FLOAT64)), 2) as pH,
                ROUND(AVG(SAFE_CAST(EC AS FLOAT64)), 2) as EC,
                ROUND(AVG(SAFE_CAST(CO3 AS FLOAT64)), 2) as CO3,
                ROUND(AVG(SAFE_CAST(HCO3 AS FLOAT64)), 2) as HCO3,
                ROUND(AVG(SAFE_CAST(Cl AS FLOAT64)), 2) as Cl,
                ROUND(AVG(SAFE_CAST(SO4 AS FLOAT64)), 2) as SO4,
                ROUND(AVG(SAFE_CAST(NO3 AS FLOAT64)), 2) as NO3,
                ROUND(AVG(SAFE_CAST(PO4 AS FLOAT64)), 2) as PO4,
                ROUND(AVG(SAFE_CAST(TH AS FLOAT64)), 2) as TH,
                ROUND(AVG(SAFE_CAST(Ca AS FLOAT64)), 2) as Ca,
                ROUND(AVG(SAFE_CAST(Mg AS FLOAT64)), 2) as Mg,
                ROUND(AVG(SAFE_CAST(Na AS FLOAT64)), 2) as Na,
                ROUND(AVG(SAFE_CAST(K AS FLOAT64)), 2) as K,
                ROUND(AVG(SAFE_CAST(F AS FLOAT64)), 2) as F,
                ROUND(AVG(SAFE_CAST(TDS AS FLOAT64)), 2) as TDS,
                ROUND(AVG(SAFE_CAST(SiO2 AS FLOAT64)), 2) as SiO2,
                ROUND(AVG(SAFE_CAST(U_ppb AS FLOAT64)), 2) as U_ppb
            FROM unified
            GROUP BY Well_ID
        )
        SELECT *,
               ST_DISTANCE(ST_GEOGPOINT(lon, lat), ST_GEOGPOINT(@u_lon, @u_lat)) AS dist_meters
        FROM grouped
        WHERE lat IS NOT NULL AND lon IS NOT NULL
        ORDER BY dist_meters ASC LIMIT 1
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("u_lat", "FLOAT64", u_lat),
        bigquery.ScalarQueryParameter("u_lon", "FLOAT64", u_lon),
    ])
    return list(bq_client.query(query, job_config=job_config).result())

def fetch_dataset4_wq_2025(u_lat, u_lon):
    query = """
        SELECT District, Block, Gram_Panchayat, Revenue_Village, Habitation, 
            Latitude, Longitude, Date_of_Testing, Type_of_Test,
            Turbidity_AAL, Total_Turbidity, TDS_AAL, Total_TDS, 
            Chloride_AAL, Total_Chloride, Hardness_AAL, Total_Hardness, 
            Flouride_AAL, Total_Flouride, Nitrate_AAL, Total_Nitrate, 
            Iron_AAL, Total_Iron, Residual_Chlorine_AAL, Total_Residual_Chlorine, 
            Ammonia_AAL, Total_Ammonia, Alkalinity_AAL, Total_Alkalinity, 
            Bacteria, Total_Bacteria,
            ST_DISTANCE(ST_GEOGPOINT(Longitude, Latitude), ST_GEOGPOINT(@u_lon, @u_lat)) AS dist_meters
        FROM `inrem-data-warehouse.Dataset4.WQ_2025_06_07`
        WHERE Latitude IS NOT NULL AND Longitude IS NOT NULL
        ORDER BY dist_meters ASC LIMIT 50
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("u_lat", "FLOAT64", u_lat),
        bigquery.ScalarQueryParameter("u_lon", "FLOAT64", u_lon),
    ])
    return list(bq_client.query(query, job_config=job_config).result())

def fetch_dataset5_2324(u_lat, u_lon):
    query = """
        SELECT district,taluka,panchayat,village,habitat,lat,long,
            sample_testing_date,monsoon_phase,
            temp,color,odour,taste,Tur_NTU,pH,EC,TDS_mg_L,Alkalinity_mg_l,Chloride_mg_l,Fluoride_mg_l,Nitrate_mg_l,Sulphate,
            `Total Hardness_mg_l`,Iron_mg_l,Ca_mg_l,Mg_mg_l,Remark,
            ST_DISTANCE(ST_GEOGPOINT(long,lat), ST_GEOGPOINT(@u_lon, @u_lat)) AS dist_meters
        FROM `inrem-data-warehouse.Dataset5.2324` 
        WHERE lat IS NOT NULL AND long IS NOT NULL
        ORDER BY dist_meters ASC LIMIT 50
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("u_lat", "FLOAT64", u_lat),
        bigquery.ScalarQueryParameter("u_lon", "FLOAT64", u_lon),
    ])
    return list(bq_client.query(query, job_config=job_config).result())

@functions_framework.http
def get_nearest_habitation(request):
    headers = request.headers.get('Authorization', '')
    if headers.split()[-1] != os.environ.get('inrem_api_key'):
        return jsonify({"error": "Unauthorized"}), 401
    
    data = request.get_json(silent=True) or {}
    u_lat, u_lon = data.get('lat'), (data.get('lon') or data.get('long'))
    container = data.get('container')
    if u_lat is None or u_lon is None:
        return jsonify({"error": "Missing coords"}), 422

    try:
        # 1. Fetch all data in parallel based on container
        with ThreadPoolExecutor(max_workers=5) as executor:
            # public data that is always shared
            tasks = {
                'prop': executor.submit(fetch_properties, float(u_lat), float(u_lon)),  # ibm
                'ah': executor.submit(fetch_habitations, float(u_lat), float(u_lon)),  # datagovin
                'ds': executor.submit(fetch_district_summary, float(u_lat), float(u_lon)),  # datagovin district summary
                'cgwb': executor.submit(fetch_cgwb_historical, float(u_lat), float(u_lon))  # cgwb
            }
            # Add container-specific tasks
            if container == 'dataset5':
                tasks['dataset5'] = executor.submit(fetch_dataset5_2324, float(u_lat), float(u_lon))
            else:
                tasks['dataset4'] = executor.submit(fetch_dataset4_wq_2025, float(u_lat), float(u_lon))

            # f_prop = executor.submit(fetch_properties, float(u_lat), float(u_lon)) # ibm
            # f_ah = executor.submit(fetch_habitations, float(u_lat), float(u_lon)) # datagovin
            # f_ds = executor.submit(fetch_district_summary, float(u_lat), float(u_lon)) # datagovin district summary
            # f_cgwb = executor.submit(fetch_cgwb_historical, float(u_lat), float(u_lon)) # cgwb
            # f_dataset4 = executor.submit(fetch_dataset4_wq_2025, float(u_lat), float(u_lon)) # dataset4
            
            # prop_results = f_prop.result()
            # ah_results = f_ah.result()
            # ds_results = f_ds.result()
            # cgwb_results = f_cgwb.result()
            # res_dataset4 = f_dataset4.result()

            # public datasets always shared
            prop_results = tasks['prop'].result()
            ah_results = tasks['ah'].result()
            ds_results = tasks['ds'].result()
            cgwb_results = tasks['cgwb'].result()

            # container datasets if it exists
            res_dataset4 = tasks['dataset4'].result() if 'dataset4' in tasks else None
            res_dataset5 = tasks['dataset5'].result() if 'dataset5' in tasks else None


        output_chunks = []
        skip_list = {'LAT', 'LONG', 'LATITUDE', 'LONGITUDE', 'SR_NO', 'S.NO', 'UID', 'AGENCY', 'DATA_SOURCE', 'VILLAGE', 'TALUKA', 'DISTRICT'}

        # 2. Properties (IBM Data) - 100KM Logic
        if prop_results:
            first = prop_results[0]
            dist_km = round(first['dist_meters'] / 1000, 2)
            
            if dist_km <= 100:
                output_chunks.append("*CGWB NAQUIM Data*\n🔗 https://bit.ly/3OWUO26")
                target_coord = (first['latitude'], first['longitude'])
                v_name = clean_val(first['loc_village']) or "Unknown"
                output_chunks.append(f"Village: {v_name} {dist_km} km")
                output_chunks.append("Parameters affected by:")
                
                param_map = defaultdict(lambda: {"values": [], "unit": ""})
                for row in prop_results:
                    if (row['latitude'], row['longitude']) != target_coord: break
                    p = clean_val(row['parameter'])
                    if p.upper() in skip_list or not clean_val(row['value']): continue
                    
                    try:
                        param_map[p]["values"].append(float(clean_val(row['value'])))
                        if not param_map[p]["unit"]: param_map[p]["unit"] = clean_val(row['unit'])
                    except ValueError:
                        param_map[p]["values"].append(clean_val(row['value']))

                for p in sorted(param_map.keys()):
                    vals = param_map[p]["values"]
                    if all(isinstance(v, (int, float)) for v in vals):
                        avg_v = round(sum(vals) / len(vals), 2)
                        output_chunks.append(f"  • {p}: {avg_v} {param_map[p]['unit']}".strip())
                    else:
                        unique_v = ", ".join(set(map(str, vals)))
                        output_chunks.append(f"  • {p}: {unique_v}")
                        output_chunks.append("\n---\n")
            # else:
            #     output_chunks.append("Nothing in 100km radius")
        else:
            output_chunks.append("No data found")
            output_chunks.append("\n---\n")


        # 3. Affected Habitations (Datagovin) - 100KM Logic
        if ah_results:
            first = ah_results[0]
            dist_km_ah = round(first['dist_meters'] / 1000, 2)
            
            if dist_km_ah <= 100:
                output_chunks.append("*Open Government Data Platform - Data.gov.in*\n🔗 https://bit.ly/4uh65dB\n⚠️ WQ Affected Habitations Detail\n📍 *Closest Affected Location*\n")
                target_coord_ah = (first['Latitude'], first['Longitude'])
                loc_label = f"{clean_val(first['district'])}/{clean_val(first['block'])}/{clean_val(first['village'])}"
                
                contaminants = set()
                for row in ah_results:
                    if (row['Latitude'], row['Longitude']) != target_coord_ah: break
                    if row['parameter']: contaminants.add(clean_val(row['parameter']))
                
                output_chunks.append(f"Location: {loc_label} ({dist_km_ah} km)")
                output_chunks.append(f"Contaminants: {', '.join(sorted(contaminants))}")
                output_chunks.append("\n---\n")
            # else:
            #     output_chunks.append("Nothing in 100km radius")
        else:
            output_chunks.append("No data found")
            output_chunks.append("\n---\n")


        # 4. District Summary (No 100KM logic)
        if ds_results:
            row = ds_results[0]
            dist_ds = round(row['dist_meters'] / 1000, 2)
            
            if dist_ds <= 100:
                output_chunks.append(f"*Affected Habitations in Nearest Districts:*\nDistrict: {clean_val(row['district'])}, {clean_val(row['state'])}\nDistance: ({dist_ds} km)")
                output_chunks.append("Affected by:")
                found_summary = False
                for col in ['Fluoride', 'Salinity', 'Nitrate', 'Iron', 'Arsenic']:
                    val = row.get(col)
                    if val and val > 0:
                        output_chunks.append(f"  • {col}: {val} habitations")
                        found_summary = True
                output_chunks.append("\n---\n")
                if not found_summary:
                    output_chunks.append("  • No major contaminants reported in summary.")
            # else:
            #     output_chunks.append("Nothing in 100km radius")
            
        else:
            output_chunks.append("No data found!")
            output_chunks.append("\n---\n")


        if cgwb_results:
            first = cgwb_results[0]
            dist_km_cgwb = round(first['dist_meters'] / 1000, 2)
            
            if dist_km_cgwb <= 100:
                output_chunks.append("*CGWB Historical Data (2019-2021 Averages)*")
                loc_label = f"{clean_val(first['district'])}/{clean_val(first['block'])}/{clean_val(first['village'])}"
                output_chunks.append(f"Location: {loc_label} ({dist_km_cgwb} km)")
                output_chunks.append("Average Chemical Values:")
                
                chem_cols = ['pH', 'EC', 'CO3', 'HCO3', 'Cl', 'SO4', 'NO3', 'PO4', 'TH', 'Ca', 'Mg', 'Na', 'K', 'F', 'TDS', 'SiO2', 'U_ppb']
                found_chemicals = False
                for col in chem_cols:
                    val = first.get(col)
                    if val is not None:
                        output_chunks.append(f"  • {col}: {val}")
                        found_chemicals = True
                output_chunks.append("\n---\n")
                
                if not found_chemicals:
                    output_chunks.append("  • No valid chemical data found.")
            # else:
            #     output_chunks.append("Nothing in 100km radius")
        else:
            output_chunks.append("No data found")
            output_chunks.append("\n---\n")
        

        if res_dataset4:
            first = res_dataset4[0]
            dist_km = round(first['dist_meters'] / 1000, 2)
            
            if dist_km <= 100:
                output_chunks.append("*Dataset4 Water Quality Testing Report (2025)*\n*Field Survey Counts*")
                target_coord = (first['Latitude'], first['Longitude'])
                loc_name = f"{clean_val(first['Habitation'])}, {clean_val(first['Revenue_Village'])}"
                output_chunks.append(f"Location: {loc_name} ({dist_km} km)")
                output_chunks.append(f"Block/Dist: {clean_val(first['Block'])} / {clean_val(first['District'])}")
                output_chunks.append("Points exceeding Acceptable Limit (AAL):")

                # Map of Display Name -> (AAL Column Name, Total Column Name)
                param_mapping = {
                    "Turbidity": ("Turbidity_AAL", "Total_Turbidity"),
                    "TDS": ("TDS_AAL", "Total_TDS"),
                    "Chloride": ("Chloride_AAL", "Total_Chloride"),
                    "Hardness": ("Hardness_AAL", "Total_Hardness"),
                    "Fluoride": ("Flouride_AAL", "Total_Flouride"),
                    "Nitrate": ("Nitrate_AAL", "Total_Nitrate"),
                    "Iron": ("Iron_AAL", "Total_Iron"),
                    "Res. Chlorine": ("Residual_Chlorine_AAL", "Total_Residual_Chlorine"),
                    "Ammonia": ("Ammonia_AAL", "Total_Ammonia"),
                    "Alkalinity": ("Alkalinity_AAL", "Total_Alkalinity"),
                    "Bacteria": ("Bacteria", "Total_Bacteria")
                }

                # Aggregators
                aggregated_data = defaultdict(lambda: {"failed": 0, "total": 0})

                for row in res_dataset4:
                    if (row['Latitude'], row['Longitude']) != target_coord: break
                    
                    for display_name, (aal_col, total_col) in param_mapping.items():
                        try:
                            # Add counts to aggregator to handle multiple surveys at same spot
                            aggregated_data[display_name]["failed"] += int(row[aal_col] or 0)
                            aggregated_data[display_name]["total"] += int(row[total_col] or 0)
                        except (ValueError, TypeError):
                            continue

                # Build the output lines
                found_contamination = False
                for param in sorted(aggregated_data.keys()):
                    counts = aggregated_data[param]
                    if counts["failed"] > 0:
                        output_chunks.append(f"  • {param}: {counts['failed']} / {counts['total']} points")
                        found_contamination = True
                # output_chunks.append("\n---\n")
                
                if not found_contamination:
                    output_chunks.append("  • All parameters within acceptable limits.")
                
            # else:
            #     output_chunks.append("Nothing in 100Km radius.")

        else:
            output_chunks.append("No data found")

        if res_dataset5:
            first = res_dataset5[0]
            dist_km_dataset5 = round(first['dist_meters'] / 1000, 2)
            
            if dist_km_dataset5 <= 100:
                output_chunks.append("*Dataset5 Lab Results (2023-24)*")
                loc_label = f"{clean_val(first['district'])}/{clean_val(first['taluka'])}/{clean_val(first['panchayat'])}/{clean_val(first['habitat'])}"
                output_chunks.append(f"Location: {loc_label} ({dist_km_dataset5} km)")
                output_chunks.append("Results:")
                
                chem_cols = ['Tur_NTU', 'pH', 'EC', 'TDS_mg_L', 'Alkalinity_mg_l', 'Chloride_mg_l', 'Fluoride_mg_l', 'Nitrate_mg_l', 'Sulphate', 'Total Hardness_mg_l', 'Iron_mg_l', 'Ca_mg_l', 'Mg_mg_l']
                found_chemicals = False
                for col in chem_cols:
                    val = first.get(col)
                    if val is not None:
                        output_chunks.append(f"  • {col}: {val}")
                        found_chemicals = True
                output_chunks.append("\n---\n")
                
                if not found_chemicals:
                    output_chunks.append("  • No valid chemical data found.")
            # else:
            #     output_chunks.append("Nothing in 100km radius")
        else:
            output_chunks.append("No data found")
            output_chunks.append("\n---\n")


        return jsonify({"display_text": "\n".join(output_chunks).strip()}), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500
