This folder defines a local Spark 3.5.1 standalone master/worker cluster and JupyterLab service with Docker Compose. It also includes a CSV Spark job and sample input data. This is a local development setup, not a cloud deployment.

---

## **Prerequisites**

Before starting, make sure you have the following installed:

### **Step 0: Install Docker Desktop**

Download and install Docker Desktop:

* [https://www.docker.com/products/docker-desktop/](https://www.docker.com/products/docker-desktop/)

### **Step 1: Install Git (if not already installed)**

Download from:

* [https://git-scm.com/install/](https://git-scm.com/install/)

---

## **Setup Instructions**

### **Step 2: Create a Project Directory**

Create a folder for your setup, for example:

```
spark_setup
```

### **Step 3: Clone the Repository**

Inside the directory, run:

```
git clone https://github.com/manisnitt/spark_local_setup.git
```


---

### **Step 4: Build & Start the Cluster**

Inside the project folder, run:

```
docker compose up -d --build
```

This will:

* Build the custom Jupyter + Spark image
* Start Spark Master, Spark Worker, and Jupyter Notebook

---

### **Step 5: Verify Containers Are Running**

Open **Docker Desktop** and go to **Containers**.
You should see the following running:

* `spark-master`
* `spark-worker`
* `jupyter`

---

### **Step 6: Submit a Spark Job**

To run `job.py` inside the cluster, execute in vs code terminal:

```
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-app/job.py
```


---

## 🔵 **Optional Features**

### **1. Launch Jupyter Notebook with Spark**

Open JupyterLab at `http://localhost:8888/lab`.

```
The Compose configuration disables the Jupyter token. Keep this service bound to a trusted local machine; do not expose its port to an untrusted network.

### **2. Adjust Spark Worker Memory**

If your system does not have enough RAM, you can lower memory allocation.

Edit `docker-compose.yaml`:

```
SPARK_WORKER_MEMORY=8G
```

The checked-in worker is configured for 8 cores and 8 GB. Set lower values to fit your machine, for example:

```
SPARK_WORKER_MEMORY=4G
```

## Included Spark job

`app/job.py` reads `/opt/spark-data/input/data.csv` and writes Spark CSV output under `/opt/spark-data/output/result`. Run it from this folder with:

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-app/job.py
```

The job intentionally waits after writing output, so the command remains attached for a long time. The notebook and sample job are examples; execution has not been verified on another host.

The setup is based on [manisnitt/spark_local_setup](https://github.com/manisnitt/spark_local_setup).
