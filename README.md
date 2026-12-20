## Prerequisites

- **Python 3.x** (3.8 or later recommended)
- **MPI implementation** installed on your system (e.g., OpenMPI or MPICH)
- **`mpi4py`** Python package

### Installing MPI

- **Ubuntu / Debian:**
  ```bash
  sudo apt update && sudo apt install -y openmpi-bin libopenmpi-dev
  ```
- **Fedora:**
  ```bash
  sudo dnf install -y openmpi openmpi-devel
  module load mpi/openmpi-x86_64
  ```
- **macOS (Homebrew):**
  ```bash
  brew install open-mpi
  ```

---

## Setup

1. Clone the repository and navigate into the project directory:
   ```bash
   git clone https://github.com/sergerogozin/final-project-558.git
   cd final-project-558
   ```

2. Create and activate a virtual environment:
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   ```

3. Install dependencies:
   ```bash
   pip install mpi4py
   ```

---

## Running the Simulation

The simulation requires **4 MPI processes**: 1 driver process to coordinate the workload and 3 storage processes hosting the virtual nodes.

```bash
mpiexec -n 4 python node.py
```

*(Note: If you are using OpenMPI on a machine with fewer than 4 physical cores, add the `--oversubscribe` flag: `mpiexec --oversubscribe -n 4 python <script_name>.py`.)*


## Output

Upon completion, the script outputs summary statistics (mean and median execution time in ms for Experiment 1; median peak and overall maximum concurrent object versions for Experiment 2) to `stdout` / `<output_file.csv>`.
