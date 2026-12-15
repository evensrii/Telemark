import subprocess
import os
from datetime import datetime
from Helper_scripts.github_functions import compare_to_github, get_last_commit_time
from Helper_scripts.utility_functions import delete_files_in_temp_folder
import re
import sys

# Paths and configurations
base_path = os.getenv("PYTHONPATH")
if base_path is None:
    raise ValueError("PYTHONPATH environment variable is not set")

LOG_DIR = os.path.join(base_path, "Automatisering", "Task scheduler", "logs")
os.makedirs(LOG_DIR, exist_ok=True)

MASTER_LOG_FILE = os.path.join(LOG_DIR, "00_master_run_weekly.log")
EMAIL_LOG_FILE = os.path.join(LOG_DIR, "00_email_weekly.log")
CONDA_ENV = "analyse"
PYTHON_PATH = os.getenv("PYTHONPATH")
if PYTHON_PATH is None:
    raise ValueError("PYTHONPATH environment variable is not set")

TEMP_FOLDER = os.environ.get("TEMP_FOLDER")
if TEMP_FOLDER is None:
    raise ValueError("TEMP_FOLDER environment variable is not set")

SCRIPTS = [  
    ## Arbeid og næringsliv
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Virksomheter/enhetsregisteret_hovedenheter.py"), "Arbeid og naeringsliv - Enhetsregisteret - Hovedenheter"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Virksomheter/enhetsregisteret_underenheter.py"), "Arbeid og naeringsliv - Enhetsregisteret - Underenheter"),
    (os.path.join(PYTHON_PATH, "Queries/03_Arbeid_og_naeringsliv/Næringsliv/Virksomheter/geodata_bedrifter.py"), "Arbeid og naeringsliv - Geodata bedrifter"),

    ## Mobilitet i Telemark
    (os.path.join(PYTHON_PATH, "Queries/Rapporter og prosjekter/Mobilitet i Telemark/Trafikkulykker/trafikkulykker.py"), "Mobilitet i Telemark - Trafikkulykker"),
    (os.path.join(PYTHON_PATH, "Queries/Rapporter og prosjekter/Mobilitet i Telemark/Sykkel/sykkelindeks.py"), "Mobilitet i Telemark - Sykkelindeks"),

    ## Grenlandsbarometeret
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/vegtrafikkindeks.py"), "Bystrategi Grenland - Vegtrafikkindeks"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/trafikkutvikling_maned.py"), "Bystrategi Grenland - Trafikkutvikling maned"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/sykkelindeks.py"), "Bystrategi Grenland - Sykkelindeks"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/tellepunkter.py"), "Bystrategi Grenland - Tellepunkter"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/dogntrafikk_tellepunkter.py"), "Bystrategi Grenland - Dogntrafikk tellepunkter"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Trafikk/byindeks.py"), "Bystrategi Grenland - Byindeks"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/buss_punktlighet.py"), "Bystrategi Grenland - Buss punktlighet"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/buss_passasjerer.py"), "Bystrategi Grenland - Buss passasjerer"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/buss_ruter.py"), "Bystrategi Grenland - Buss ruter"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/jernbane_passasjerer.py"), "Bystrategi Grenland - Jernbane passasjerer"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/jernbane_punktlighet.py"), "Bystrategi Grenland - Jernbane punktlighet"),
    (os.path.join(PYTHON_PATH, "Queries/Bystrategi_Grenland/Kollektivtransport/jernbane_stasjoner.py"), "Bystrategi Grenland - Jernbane stasjoner"),
]

# Initialize master log
with open(MASTER_LOG_FILE, "w", encoding="utf-8") as log_file:
    log_file.write(f"[{datetime.now()}] Master script initialized\n")


def run_script(script_path, task_name):
    """Run a single script in the Conda environment and log its result."""
    script_name = os.path.basename(script_path) #Eks. "innvandrere_botid.py"
    # Use the task name as-is for the log file name
    script_log_file = os.path.join(LOG_DIR, f"{task_name}.log") #Eks. "Innvandrere - Botid.log"
    timestamp = datetime.now().strftime("%d.%m.%Y  %H:%M:%S")
    status = "Completed"
    new_data = "No"
    last_commit = None  # Initialize last_commit at the start

    try:
        # First read the script content to extract github_folder and file_name
        try:
            with open(script_path, 'r', encoding='utf-8') as f:
                script_content = f.read()
                
            # Extract github_folder and potential file names
            github_folder_match = re.search(r'github_folder\s*=\s*["\']([^"\']+)["\']', script_content)
            file_name_matches = re.findall(r'file_name\d*\s*=\s*["\']([^"\']+)["\']', script_content)
            
            github_folder = github_folder_match.group(1) if github_folder_match else None

            # Get the last commit time for the CSV files if we found the necessary info
            if github_folder and file_name_matches:
                from Helper_scripts.github_functions import get_last_commit_time
                # Get the most recent commit time among all related files
                commit_times = []
                for file_name in file_name_matches:
                    file_path = f"{github_folder}/{file_name}"
                    commit_time = get_last_commit_time(file_path)
                    if commit_time:
                        commit_times.append(commit_time)
                
                if commit_times:
                    # Use the most recent commit time
                    last_commit = max(commit_times)
            elif github_folder and not file_name_matches:
                # Fallback for scripts with dynamic file names
                # Use the github_folder path to get the most recent commit to any file in it
                from Helper_scripts.github_functions import get_last_commit_time
                last_commit = get_last_commit_time(github_folder)
        except Exception as e:
            print(f"Warning: Could not extract file information from {script_path}: {e}")
            # Continue execution even if we can't get the commit time
        
        # Run the script and capture its output
        result = subprocess.run(
            [
                "conda",
                "run",
                "-n",
                CONDA_ENV,
                "python",
                script_path,
            ],
            capture_output=True,
            text=True,
            check=True,
        )

        # Write script output to its log file
        with open(script_log_file, "w", encoding="utf-8") as log:
            log.write(result.stdout)
            if result.stderr:
                log.write("\nErrors/Warnings:\n")
                log.write(result.stderr)

        # Check if new data was detected
        if "New data detected" in result.stdout or "New data detected" in result.stderr:
            new_data = "Yes"

    except subprocess.CalledProcessError as e:
        status = "Failed"
        # Write error output to the script's log file
        with open(script_log_file, "w", encoding="utf-8") as log:
            if e.stdout:
                log.write(e.stdout)
            if e.stderr:
                log.write("\nErrors:\n")
                log.write(e.stderr)

    # Log to master log file
    with open(MASTER_LOG_FILE, "a", encoding="utf-8") as log:
        log_entry = f"[{timestamp}] {task_name}: {script_name}: {status}, {new_data}"
        if last_commit:
            log_entry += f", {last_commit}"
        log.write(log_entry + "\n")


def send_email():
    """Call the email script to format and send the email."""
    with open(EMAIL_LOG_FILE, "w", encoding="utf-8") as email_log:
        # Dynamically construct the path to the email script
        python_path = os.getenv("PYTHONPATH")
        if python_path is None:
            raise ValueError("PYTHONPATH environment variable is not set")
        
        email_script_path = os.path.join(
            python_path, "Automatisering", "Task scheduler", "email_when_run_completed.py"
        )
        
        # Quote the script path to handle spaces and add --weekly flag
        command = f'cmd.exe /c "conda activate {CONDA_ENV} && python \"{email_script_path}\" --weekly"'
        subprocess.run(command, shell=True, stdout=email_log, stderr=subprocess.STDOUT)


def main():
    """Main function to execute all scripts and send the email."""
    # Clear all logs except readme.txt
    for file in os.listdir(LOG_DIR):
        if file != "readme.txt":
            os.remove(os.path.join(LOG_DIR, file))

    # Run each script
    for script, task_name in SCRIPTS:
        run_script(script, task_name)

    # Send email
    send_email()

    # Clean up individual status log files from the Python/Log folder
    status_log_dir = os.path.join(PYTHON_PATH, "Log")
    if os.path.exists(status_log_dir):
        for file in os.listdir(status_log_dir):
            if (file.startswith("new_data_status_") and file.endswith(".log")) or \
               (file.startswith("last_commit_") and file.endswith(".log")):
                try:
                    os.remove(os.path.join(status_log_dir, file))
                except Exception as e:
                    print(f"Warning: Could not remove status file {file}: {e}")

    # Final log entry
    with open(MASTER_LOG_FILE, "a", encoding="utf-8") as master_log:
        master_log.write(f"[{datetime.now()}] Master script completed\n")


if __name__ == "__main__":
    main()
