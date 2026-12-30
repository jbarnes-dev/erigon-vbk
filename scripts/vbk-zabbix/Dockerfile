FROM python:3.13-slim
WORKDIR /check
COPY vbk_status.py vbk_status.conf template.xml test_vbk_status.py ./
RUN python -m compileall -q . && python -m tabnanny . && python -m unittest -v
CMD ["python", "-B", "-m", "unittest", "-v"]
