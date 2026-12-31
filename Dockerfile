# Datamesh Console のイメージ。クラスタではビルドせず、quay.io/nmushino/datamesh-console から取得する。
# ビルド: podman build -t quay.io/nmushino/datamesh-console:dev .   (公開は .github/workflows/images.yml)
FROM registry.access.redhat.com/ubi9/python-311:latest

ENV HOST=0.0.0.0 PORT=8080 PYTHONUNBUFFERED=1
WORKDIR /opt/app-root/src

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# OpenShift は、任意の UID (グループは 0) で動かす。設定 (settings.json) は、実行時に作る (イメージには入れない)。
# 作る UID が変わっても書けるように、ディレクトリにグループの書き込みを許す
COPY --chown=1001:0 . .
RUN chmod -R g+rwX .

USER 1001
EXPOSE 8080
CMD ["python", "app.py"]
