#!/bin/bash
# Setup ML Models Directory Structure
# This script creates the directory structure for external ML services

set -e

echo "========================================="
echo "Setting up ML Models Directory"
echo "========================================="

# Create base directories
mkdir -p ml-models/tensorrt-llm
mkdir -p ml-models/rl
mkdir -p ml-models/onnx

echo "✓ Created ml-models/tensorrt-llm/"
echo "✓ Created ml-models/rl/"
echo "✓ Created ml-models/onnx/"

# Create example model directories for TensorRT-LLM
mkdir -p ml-models/tensorrt-llm/gpt-3/1
mkdir -p ml-models/tensorrt-llm/gpt-3/tokenizer
mkdir -p ml-models/tensorrt-llm/bert-large/1
mkdir -p ml-models/tensorrt-llm/bert-large/tokenizer

echo "✓ Created example TensorRT-LLM model directories"

# Create example config files
cat > ml-models/tensorrt-llm/gpt-3/config.pbtxt << 'EOF'
name: "gpt-3"
backend: "tensorrtllm"
max_batch_size: 8

input [
  {
    name: "input_ids"
    data_type: TYPE_INT32
    dims: [-1]
  },
  {
    name: "input_lengths"
    data_type: TYPE_INT32
    dims: [1]
  }
]

output [
  {
    name: "output_ids"
    data_type: TYPE_INT32
    dims: [-1]
  }
]

instance_group [
  {
    count: 1
    kind: KIND_GPU
  }
]
EOF

cat > ml-models/tensorrt-llm/bert-large/config.pbtxt << 'EOF'
name: "bert-large"
backend: "tensorrtllm"
max_batch_size: 32

input [
  {
    name: "input_ids"
    data_type: TYPE_INT32
    dims: [-1]
  },
  {
    name: "attention_mask"
    data_type: TYPE_INT32
    dims: [-1]
  }
]

output [
  {
    name: "embeddings"
    data_type: TYPE_FP32
    dims: [768]
  }
]

instance_group [
  {
    count: 1
    kind: KIND_GPU
  }
]
EOF

echo "✓ Created example config files"

# Create placeholder files
touch ml-models/tensorrt-llm/gpt-3/1/.gitkeep
touch ml-models/tensorrt-llm/bert-large/1/.gitkeep
touch ml-models/rl/.gitkeep
touch ml-models/onnx/.gitkeep

echo "✓ Created placeholder files"

# Create example ONNX models directory structure
mkdir -p ml-models/onnx/bert-base-uncased
mkdir -p ml-models/onnx/resnet50
mkdir -p ml-models/onnx/sentiment-analysis

echo "✓ Created example ONNX model directories"

# Create .gitignore
cat > ml-models/.gitignore << 'EOF'
# Ignore model files (they are large)
*.plan
*.engine
*.mar
*.pth
*.pt
*.onnx

# Keep directory structure
!.gitkeep
!*/
EOF

echo "✓ Created .gitignore"

echo ""
echo "========================================="
echo "ML Models Directory Setup Complete!"
echo "========================================="
echo ""
echo "Directory structure:"
echo "ml-models/"
echo "├── tensorrt-llm/          # External LLM models (>1B params)"
echo "│   ├── gpt-3/"
echo "│   │   ├── config.pbtxt"
echo "│   │   ├── 1/"
echo "│   │   └── tokenizer/"
echo "│   └── bert-large/"
echo "│       ├── config.pbtxt"
echo "│       ├── 1/"
echo "│       └── tokenizer/"
echo "├── rl/                    # External RL models"
echo "└── onnx/                  # Embedded ONNX models (<1B params)"
echo "    ├── bert-base-uncased/"
echo "    ├── resnet50/"
echo "    └── sentiment-analysis/"
echo ""
echo "Next steps:"
echo ""
echo "1. ONNX Models (Embedded - Always Available):"
echo "   - Add .onnx files to ml-models/onnx/<model-name>/"
echo "   - Service-13 loads these automatically from MinIO or local path"
echo "   - No external service needed!"
echo ""
echo "2. TensorRT-LLM Models (External - Optional):"
echo "   - Add engine files to ml-models/tensorrt-llm/<model>/1/"
echo "   - Start: docker-compose --profile ml-external up -d tensorrt-llm-server"
echo ""
echo "3. RL Models (External - Optional):"
echo "   - Add .mar files to ml-models/rl/"
echo "   - Start: docker-compose --profile ml-external up -d rl-model-server"
echo ""
echo "Run Service-13 AI:"
echo "   docker-compose up -d service-13-ai"
echo ""
