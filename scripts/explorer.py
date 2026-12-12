import duckdb

F = "source/data_jobs.csv"

print("--- Les métiers et leur nombre d'offres ---")
duckdb.sql(f"select job_title_short, count(*) n from '{F}' group by 1 order by n desc").show()

print("--- Types de contrat ---")
duckdb.sql(f"select job_schedule_type, count(*) n from '{F}' group by 1 order by n desc").show()

print("--- Périodicité du salaire ---")
duckdb.sql(f"select salary_rate, count(*) n from '{F}' group by 1").show()

print("--- Top 10 des sites ---")
duckdb.sql(f"select job_via, count(*) n from '{F}' group by 1 order by n desc limit 10").show()

print("--- Valeurs renseignées ---")
duckdb.sql(f"select count(*) total, count(salary_year_avg) salaire, count(company_name) entreprise, count(job_skills) competences from '{F}'").show()

print("--- Offres par mois ---")
duckdb.sql(f"select strftime(try_cast(job_posted_date as timestamp), '%Y-%m') mois, count(*) n from '{F}' group by 1 order by 1").show()

print("--- 3 offres avec salaire ---")
duckdb.sql(f"select * from '{F}' where salary_year_avg is not null limit 3").show()