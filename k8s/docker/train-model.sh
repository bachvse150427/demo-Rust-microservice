#!/bin/bash

# ========================================
# ML Model Training Helper Script
# ========================================

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Functions
print_header() {
    echo -e "${BLUE}========================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}========================================${NC}"
}

print_success() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

print_info() {
    echo -e "${BLUE}ℹ️  $1${NC}"
}

# Check if ml-trainer container is running
check_container() {
    if ! docker ps | grep -q usc-ml-trainer; then
        print_error "ml-trainer container is not running"
        print_info "Starting ml-trainer container..."
        docker compose -f k8s/docker/docker-compose.yml --profile ml-training up -d ml-trainer
        sleep 5
    fi
    print_success "ml-trainer container is running"
}

# Check GPU availability
check_gpu() {
    print_info "Checking GPU availability..."
    if docker exec usc-ml-trainer nvidia-smi > /dev/null 2>&1; then
        print_success "GPU is available"
        docker exec usc-ml-trainer nvidia-smi --query-gpu=name,memory.total --format=csv,noheader
    else
        print_warning "GPU not available - training will use CPU"
    fi
}

# Install dependencies
install_deps() {
    local model_name=$1
    print_info "Installing dependencies for $model_name..."
    
    if [ -f "usc-22-rust-services/service-13-ai/ml-training/$model_name/requirements.txt" ]; then
        docker exec usc-ml-trainer pip install -r /workspace/ml-training/$model_name/requirements.txt
        print_success "Dependencies installed"
    else
        print_warning "No requirements.txt found for $model_name"
    fi
}

# Train model
train_model() {
    local model_name=$1
    shift
    local args="$@"
    
    print_header "Training $model_name"
    
    check_container
    check_gpu
    install_deps "$model_name"
    
    print_info "Starting training..."
    docker exec -it usc-ml-trainer python /workspace/ml-training/$model_name/trainer.py $args
    
    print_success "Training completed!"
}

# Evaluate model
evaluate_model() {
    local model_name=$1
    
    print_header "Evaluating $model_name"
    
    check_container
    
    print_info "Running evaluation..."
    docker exec -it usc-ml-trainer python /workspace/ml-training/$model_name/evaluator.py
    
    print_success "Evaluation completed!"
}

# Export model to ONNX
export_model() {
    local model_name=$1
    
    print_header "Exporting $model_name to ONNX"
    
    check_container
    
    print_info "Exporting model..."
    docker exec -it usc-ml-trainer python /workspace/ml-training/$model_name/exporter.py
    
    print_success "Export completed!"
    print_info "Model saved to: /workspace/models/$model_name/model.onnx"
}

# Upload model to MinIO
upload_model() {
    local model_name=$1
    
    print_header "Uploading $model_name to MinIO"
    
    check_container
    
    print_info "Uploading to MinIO..."
    docker exec usc-ml-trainer python -c "
from minio import Minio
import os

client = Minio('minio:9030', access_key='admin', secret_key='password', secure=False)

if not client.bucket_exists('ml-models'):
    client.make_bucket('ml-models')

model_path = f'/workspace/models/$model_name/model.onnx'
if os.path.exists(model_path):
    client.fput_object('ml-models', '$model_name/model.onnx', model_path)
    print('✅ Uploaded to MinIO: s3://ml-models/$model_name/model.onnx')
else:
    print('❌ Model file not found:', model_path)
    exit(1)
"
    
    print_success "Upload completed!"
}

# Full pipeline: train -> evaluate -> export -> upload
full_pipeline() {
    local model_name=$1
    shift
    local args="$@"
    
    print_header "Full Pipeline for $model_name"
    
    train_model "$model_name" $args
    evaluate_model "$model_name"
    export_model "$model_name"
    upload_model "$model_name"
    
    print_success "Full pipeline completed!"
    print_info "Model is ready for deployment via Service-13 AI"
}

# Interactive shell
shell() {
    check_container
    print_info "Opening shell in ml-trainer container..."
    docker exec -it usc-ml-trainer bash
}

# Jupyter notebook
jupyter() {
    check_container
    
    print_info "Installing Jupyter..."
    docker exec usc-ml-trainer pip install jupyter
    
    print_info "Starting Jupyter Notebook..."
    print_warning "Access at: http://localhost:8888"
    docker exec -it usc-ml-trainer jupyter notebook \
        --ip=0.0.0.0 \
        --port=8888 \
        --no-browser \
        --allow-root \
        --NotebookApp.token='' \
        --NotebookApp.password=''
}

# List available models
list_models() {
    print_header "Available Models"
    
    for dir in usc-22-rust-services/service-13-ai/ml-training/*/; do
        model_name=$(basename "$dir")
        if [ -f "$dir/trainer.py" ]; then
            echo -e "${GREEN}✓${NC} $model_name"
        else
            echo -e "${YELLOW}○${NC} $model_name (no trainer.py)"
        fi
    done
}

# Show usage
usage() {
    cat << EOF
${BLUE}ML Model Training Helper Script${NC}

Usage: $0 <command> [options]

Commands:
  ${GREEN}train${NC} <model_name> [args]     Train a model
  ${GREEN}evaluate${NC} <model_name>         Evaluate a trained model
  ${GREEN}export${NC} <model_name>           Export model to ONNX
  ${GREEN}upload${NC} <model_name>           Upload model to MinIO
  ${GREEN}pipeline${NC} <model_name> [args]  Run full pipeline (train -> evaluate -> export -> upload)
  ${GREEN}shell${NC}                         Open bash shell in ml-trainer container
  ${GREEN}jupyter${NC}                       Start Jupyter Notebook
  ${GREEN}list${NC}                          List available models
  ${GREEN}help${NC}                          Show this help message

Available Models:
  - rl_trading
  - content_analysis
  - fraud_detection
  - recommendation
  - reward_optimization
  - notification_optimization
  - user_behavior

Examples:
  # Train RL trading model
  $0 train rl_trading --epochs 100 --batch-size 32

  # Run full pipeline
  $0 pipeline rl_trading --epochs 50

  # Evaluate model
  $0 evaluate rl_trading

  # Export to ONNX
  $0 export rl_trading

  # Upload to MinIO
  $0 upload rl_trading

  # Open shell
  $0 shell

  # Start Jupyter
  $0 jupyter

  # List models
  $0 list

EOF
}

# Main
main() {
    if [ $# -eq 0 ]; then
        usage
        exit 0
    fi

    command=$1
    shift

    case $command in
        train)
            if [ $# -eq 0 ]; then
                print_error "Model name required"
                usage
                exit 1
            fi
            train_model "$@"
            ;;
        evaluate)
            if [ $# -eq 0 ]; then
                print_error "Model name required"
                usage
                exit 1
            fi
            evaluate_model "$1"
            ;;
        export)
            if [ $# -eq 0 ]; then
                print_error "Model name required"
                usage
                exit 1
            fi
            export_model "$1"
            ;;
        upload)
            if [ $# -eq 0 ]; then
                print_error "Model name required"
                usage
                exit 1
            fi
            upload_model "$1"
            ;;
        pipeline)
            if [ $# -eq 0 ]; then
                print_error "Model name required"
                usage
                exit 1
            fi
            full_pipeline "$@"
            ;;
        shell)
            shell
            ;;
        jupyter)
            jupyter
            ;;
        list)
            list_models
            ;;
        help|--help|-h)
            usage
            ;;
        *)
            print_error "Unknown command: $command"
            usage
            exit 1
            ;;
    esac
}

main "$@"
